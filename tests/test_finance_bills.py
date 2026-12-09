from __future__ import annotations

import tempfile
import unittest
from datetime import date, datetime, time
from pathlib import Path

import openpyxl

from memory_core.adapters.finance_bills import (
    classify_transaction,
    import_finance_file,
    load_finance_rules,
    parse_amount_cents,
    parse_bill_file,
    reconcile_cross_provider_transactions,
)
from memory_core.store import SqliteTestStore


class TestFinanceBills(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SqliteTestStore(":memory:")
        self.store.init_schema()
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self._tmpdir.name)

    def tearDown(self) -> None:
        self.store.close()
        self._tmpdir.cleanup()

    def test_parse_amount_cents_precision_and_validation(self) -> None:
        self.assertEqual(parse_amount_cents("¥1,234.50"), 123450)
        self.assertIs(type(parse_amount_cents("¥1,234.50")), int)
        self.assertEqual(parse_amount_cents("￥-50.00"), 5000)
        self.assertEqual(parse_amount_cents("-¥50.00"), 5000)
        self.assertEqual(parse_amount_cents(" 0.01\t"), 1)
        self.assertEqual(parse_amount_cents("$19.99"), 1999)
        self.assertEqual(parse_amount_cents("12.345"), 1235)
        self.assertEqual(parse_amount_cents(128.5), 12850)
        self.assertEqual(parse_amount_cents(100), 10000)
        self.assertEqual(parse_amount_cents("0.00"), 0)

        for bad in ("", "   ", "abc", "¥", "--50.00", "12.34.56", float("nan"), float("inf"), True):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    parse_amount_cents(bad)  # type: ignore[arg-type]

    def test_load_rules_and_classify_transaction(self) -> None:
        rules = load_finance_rules()
        self.assertIsInstance(rules, dict)
        self.assertIn("category_rules", rules)

        fallback_rules = load_finance_rules(self.tmp_path / "does_not_exist.yaml")
        self.assertIn("category_rules", fallback_rules)

        food = classify_transaction("美团外卖", "午餐套餐", "out", "餐饮美食", rules=rules)
        self.assertEqual(food["tx_nature"], "expense")
        self.assertEqual(food["category_l1"], "餐饮美食")
        self.assertFalse(food["exclude_from_totals"])

        refund = classify_transaction("淘宝卖家", "退款-无线鼠标", "in", "退款", rules=rules)
        self.assertEqual(refund["tx_nature"], "refund")
        self.assertFalse(refund["exclude_from_totals"])

        repay = classify_transaction("招商银行信用卡", "信用卡自动还款", "out", "信用借还", rules=rules)
        self.assertEqual(repay["tx_nature"], "credit_repayment")
        self.assertTrue(repay["exclude_from_totals"])

        transfer = classify_transaction("余额宝", "余额宝转入", "neutral", "投资理财", rules=rules)
        self.assertEqual(transfer["tx_nature"], "internal_transfer")
        self.assertTrue(transfer["exclude_from_totals"])

        invest = classify_transaction("天天基金", "沪深300ETF定投申购", "out", "", rules=rules)
        self.assertEqual(invest["tx_nature"], "investment")

        salary = classify_transaction("科技有限公司", "12月代发工资", "in", "", rules=rules)
        self.assertEqual(salary["tx_nature"], "income")
        self.assertFalse(salary["exclude_from_totals"])

    def test_gbk_alipay_csv_with_preamble_refund_repayment_and_idempotency(self) -> None:
        csv_lines = [
            "支付宝交易记录明细查询",
            "账号:[user@example.com]",
            "起始日期:[2026-12-01 00:00:00]    终止日期:[2026-12-31 23:59:59]",
            "------------------------------------------------------------------------------------",
            "导出时间:[2026-12-31 23:59:59]",
            "类型:[全部]",
            "------------------------------------------------------------------------------------",
            "交易时间,交易分类,交易对方,对方账号,商品说明,收/支,金额,收/付款方式,交易状态,交易订单号,商家订单号,备注",
            "2026-12-02 14:20:00\t,数码电器,苹果官方旗舰店,apple@alipay.com,AirPods Pro\t,支出,\"￥1,234.50\",招商银行储蓄卡,交易成功,202612020001\t,M001\t,  ",
            "2026-12-03 09:10:00\t,日用百货,淘宝商户,shop@alipay.com,退款-无线鼠标,不计收支,￥89.00,余额,退款成功,202612030002\t,M002\t,原路退回",
            "2026-12-04 10:00:00\t,信用借还,招商银行信用卡,cmb@alipay.com,信用卡还款,不计收支,\"￥5,000.00\",招商银行储蓄卡,交易成功,202612040003\t,M003\t,",
            "------------------------------------------------------------------------------------",
            "共3笔记录",
        ]
        gbk_path = self.tmp_path / "alipay_202612_gbk.csv"
        gbk_path.write_bytes("\r\n".join(csv_lines).encode("gbk"))

        res1 = import_finance_file(self.store, gbk_path, account_label="支付宝主号")
        self.assertEqual(res1["provider"], "alipay")
        self.assertEqual(res1["parsed"], 3)
        self.assertEqual(res1["inserted"], 3)
        self.assertEqual(res1["skipped"], 0)
        self.assertEqual(res1["dirty_periods"], ["2026-12"])

        all_rows = self.store.list_transactions(include_excluded=True)
        self.assertEqual(len(all_rows), 3)
        by_ext = {r["external_tx_id"]: r for r in all_rows}

        purchase = by_ext["202612020001"]
        self.assertEqual(purchase["amount_cents"], 123450)
        self.assertIs(type(purchase["amount_cents"]), int)
        self.assertEqual(purchase["currency"], "CNY")
        self.assertEqual(purchase["direction"], "out")
        self.assertEqual(purchase["tx_nature"], "expense")
        self.assertFalse(purchase["exclude_from_totals"])
        self.assertEqual(purchase["sensitivity_tier"], "vault")

        refund = by_ext["202612030002"]
        self.assertEqual(refund["amount_cents"], 8900)
        self.assertEqual(refund["tx_nature"], "refund")

        repay = by_ext["202612040003"]
        self.assertEqual(repay["amount_cents"], 500000)
        self.assertEqual(repay["tx_nature"], "credit_repayment")
        self.assertTrue(repay["exclude_from_totals"])

        # Re-importing the exact same file MUST be 100% idempotent
        res2 = import_finance_file(self.store, gbk_path, account_label="支付宝主号")
        self.assertEqual(res2["parsed"], 3)
        self.assertEqual(res2["inserted"], 0)
        self.assertEqual(res2["skipped"], 3)

        # Also verify GB18030 with half-width ¥ (\u00a5) parses identically
        gb18030_lines = [
            "支付宝交易记录明细查询",
            "账号:[user@example.com]",
            "---------------------------------",
            "交易时间,交易分类,交易对方,对方账号,商品说明,收/支,金额,收/付款方式,交易状态,交易订单号,商家订单号,备注",
            "2026-12-08 11:00:00\t,餐饮美食,瑞幸咖啡,luckin@alipay.com,生椰拿铁,支出,\"¥1,234.50\",花呗,交易成功,202612080009\t,M009\t,",
        ]
        gb18030_path = self.tmp_path / "alipay_gb18030.csv"
        gb18030_path.write_bytes("\n".join(gb18030_lines).encode("gb18030"))
        provider, parsed = parse_bill_file(gb18030_path)
        self.assertEqual(provider, "alipay")
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["amount_cents"], 123450)

    def test_wechat_pay_xlsx_with_preamble_and_multi_currency(self) -> None:
        xlsx_path = self.tmp_path / "wechat_pay_202612.xlsx"
        wb = openpyxl.Workbook()
        try:
            ws = wb.active
            assert ws is not None
            ws.append(["微信支付账单明细"])
            ws.append(["微信昵称：[Tester]"])
            ws.append(["起始时间：[2026-12-01 00:00:00] 终止时间：[2026-12-31 23:59:59]"])
            ws.append(["导出类型：[全部]"])
            ws.append(["导出时间：[2026-12-31 23:59:59]"])
            ws.append(["共3笔记录"])
            ws.append(["收入：0笔 0.00元"])
            ws.append(["支出：3笔"])
            ws.append(["中性交易：0笔 0.00元"])
            ws.append(["注："])
            ws.append(["1.充值/提现/理财通购买/零钱通存取/信用卡还款等交易，将计入中性交易"])
            ws.append(["2.本明细仅展示当前账单中的交易"])
            ws.append(["----------------------微信支付账单明细列表--------------------"])
            ws.append(
                [
                    "交易时间",
                    "交易类型",
                    "交易对方",
                    "商品",
                    "收/支",
                    "金额(元)",
                    "支付方式",
                    "当前状态",
                    "交易单号",
                    "商户单号",
                    "备注",
                    "币种",
                ]
            )
            ws.append(
                [
                    "2026-12-06 08:30:00",
                    "商户消费",
                    "星巴克",
                    "美式咖啡",
                    "支出",
                    "¥38.50",
                    "零钱",
                    "支付成功",
                    "WX20261206001\t",
                    "M101",
                    "/",
                    "CNY",
                ]
            )
            ws.append(
                [
                    "2026-12-06 09:00:00",
                    "商户消费",
                    "OpenAI",
                    "ChatGPT Plus",
                    "支出",
                    "$20.00",
                    "Visa尾号1234",
                    "支付成功",
                    "WX20261206002\t",
                    "M102",
                    "/",
                    "USD",
                ]
            )
            ws.append(
                [
                    "2026-12-07 19:15:00",
                    "商户消费",
                    "Cursor",
                    "Pro Plan",
                    "支出",
                    20.0,
                    "Visa尾号1234",
                    "支付成功",
                    "WX20261206003\t",
                    "M103",
                    "/",
                    "USD",
                ]
            )
            wb.save(xlsx_path)
        finally:
            wb.close()

        res = import_finance_file(self.store, xlsx_path, account_label="微信个人")
        self.assertEqual(res["provider"], "wechat_pay")
        self.assertEqual(res["parsed"], 3)
        self.assertEqual(res["inserted"], 3)
        self.assertEqual(res["dirty_periods"], ["2026-12"])

        agg = self.store.aggregate_transactions(direction="out", group_by="none")
        by_ccy = {row["currency"]: row["total_cents"] for row in agg}
        self.assertEqual(by_ccy, {"CNY": 3850, "USD": 4000})

    def test_cross_provider_reconciliation_prevents_double_counting_and_marks_dirty(self) -> None:
        bank_csv = "\n".join(
            [
                "招商银行交易流水明细",
                "账号: 6225****8888",
                "-----------------------------------------",
                "交易时间,收/支,金额,币种,对方户名,交易摘要,交易流水号",
                "2026-12-05 12:00:30,支出,128.50,CNY,财付通-微信支付,快捷支付,BANK001",
            ]
        )
        wx_csv = "\n".join(
            [
                "微信支付账单明细",
                "微信昵称：[Tester]",
                "----------------------微信支付账单明细列表--------------------",
                "交易时间,交易类型,交易对方,商品,收/支,金额(元),支付方式,当前状态,交易单号,商户单号,备注",
                "2026-12-05 12:00:05,商户消费,美团外卖,工作餐,支出,¥128.50,招商银行储蓄卡,支付成功,WX001\t,M001\t,/",
            ]
        )
        bank_path = self.tmp_path / "bank_202612.csv"
        wx_path = self.tmp_path / "wechat_202612.csv"
        bank_path.write_bytes(bank_csv.encode("utf-8-sig"))
        wx_path.write_bytes(wx_csv.encode("utf-8-sig"))

        r_bank = import_finance_file(self.store, bank_path, account_label="招行储蓄卡")
        self.assertEqual(r_bank["provider"], "bank")
        self.assertEqual(r_bank["inserted"], 1)
        self.assertEqual(r_bank["reconciled"], 0)

        r_wx = import_finance_file(self.store, wx_path, account_label="微信零钱")
        self.assertEqual(r_wx["provider"], "wechat_pay")
        self.assertEqual(r_wx["inserted"], 1)
        self.assertEqual(r_wx["reconciled"], 1)
        self.assertEqual(r_wx["dirty_periods"], ["2026-12"])

        all_tx = self.store.list_transactions(include_excluded=True)
        bank_row = next(r for r in all_tx if r["provider"] == "bank")
        wx_row = next(r for r in all_tx if r["provider"] == "wechat_pay")

        self.assertTrue(bank_row["exclude_from_totals"])
        self.assertEqual(bank_row["reconciled_with_id"], wx_row["id"])
        self.assertFalse(wx_row["exclude_from_totals"])

        # Totals MUST be exact 12850 fen (NOT 25700!)
        totals = self.store.aggregate_transactions(direction="out", group_by="none")
        self.assertEqual(len(totals), 1)
        self.assertEqual(totals[0]["currency"], "CNY")
        self.assertEqual(totals[0]["total_cents"], 12850)

        # finance:2026-12 MUST be marked dirty with max_tier='vault'
        dirty = self.store.list_dirty_dossiers()
        fin_dirty = [d for d in dirty if d["dossier_key"] == "finance:2026-12"]
        self.assertEqual(len(fin_dirty), 1)
        self.assertEqual(fin_dirty[0]["max_tier"], "vault")
        self.assertEqual(fin_dirty[0]["dossier_type"], "finance_monthly")
        self.assertEqual(fin_dirty[0]["domain_code"], "finance_invest")
        self.assertEqual(fin_dirty[0]["period_label"], "2026-12")

    def test_reconciliation_provider_preference_window_currency_and_single_use(self) -> None:
        # Insert rows directly to test tricky reconciliation edge cases
        res = self.store.insert_transactions(
            [
                # Provider preference: bank says 支付宝 at 12:00:30; alipay at 12:00:05 vs wechat at 12:00:29
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T12:00:30+08:00",
                    "direction": "out",
                    "amount_cents": 6600,
                    "currency": "CNY",
                    "counterparty": "支付宝-消费",
                    "dedup_hash": "b_pref",
                },
                {
                    "source_id": "finance:alipay",
                    "provider": "alipay",
                    "occurred_at": "2026-12-10T12:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 6600,
                    "currency": "CNY",
                    "counterparty": "盒马鲜生",
                    "dedup_hash": "a_pref",
                },
                {
                    "source_id": "finance:wechat_pay",
                    "provider": "wechat_pay",
                    "occurred_at": "2026-12-10T12:00:29+08:00",
                    "direction": "out",
                    "amount_cents": 6600,
                    "currency": "CNY",
                    "counterparty": "某便利店",
                    "dedup_hash": "w_pref",
                },
                # Single-use app row: 2 bank rows vs 1 wechat row (amount 2800)
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T13:00:10+08:00",
                    "direction": "out",
                    "amount_cents": 2800,
                    "currency": "CNY",
                    "counterparty": "财付通支付",
                    "dedup_hash": "b_single_1",
                },
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T13:01:00+08:00",
                    "direction": "out",
                    "amount_cents": 2800,
                    "currency": "CNY",
                    "counterparty": "财付通支付",
                    "dedup_hash": "b_single_2",
                },
                {
                    "source_id": "finance:wechat_pay",
                    "provider": "wechat_pay",
                    "occurred_at": "2026-12-10T13:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 2800,
                    "currency": "CNY",
                    "counterparty": "瑞幸咖啡",
                    "dedup_hash": "w_single_1",
                },
                # Outside 180s window (300s apart) -> MUST NOT reconcile
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T14:05:00+08:00",
                    "direction": "out",
                    "amount_cents": 9900,
                    "currency": "CNY",
                    "counterparty": "网联清算",
                    "dedup_hash": "b_far",
                },
                {
                    "source_id": "finance:alipay",
                    "provider": "alipay",
                    "occurred_at": "2026-12-10T14:00:00+08:00",
                    "direction": "out",
                    "amount_cents": 9900,
                    "currency": "CNY",
                    "counterparty": "京东商城",
                    "dedup_hash": "a_far",
                },
                # Different currency (USD vs CNY) -> MUST NOT reconcile
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T15:00:10+08:00",
                    "direction": "out",
                    "amount_cents": 5000,
                    "currency": "USD",
                    "counterparty": "银联代扣",
                    "dedup_hash": "b_usd",
                },
                {
                    "source_id": "finance:alipay",
                    "provider": "alipay",
                    "occurred_at": "2026-12-10T15:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 5000,
                    "currency": "CNY",
                    "counterparty": "餐饮店",
                    "dedup_hash": "a_cny",
                },
                # Non-rail direct bank merchant -> MUST NOT reconcile
                {
                    "source_id": "finance:bank",
                    "provider": "bank",
                    "occurred_at": "2026-12-10T16:00:10+08:00",
                    "direction": "out",
                    "amount_cents": 4500,
                    "currency": "CNY",
                    "counterparty": "星巴克直刷POS",
                    "dedup_hash": "b_direct",
                },
                {
                    "source_id": "finance:wechat_pay",
                    "provider": "wechat_pay",
                    "occurred_at": "2026-12-10T16:00:05+08:00",
                    "direction": "out",
                    "amount_cents": 4500,
                    "currency": "CNY",
                    "counterparty": "星巴克",
                    "dedup_hash": "w_direct",
                },
            ]
        )
        self.assertEqual(res["inserted"], 12)

        recon1 = reconcile_cross_provider_transactions(self.store, window_sec=180)
        self.assertEqual(recon1, {"reconciled": 2})

        # Second call MUST reconcile 0 (single-use app row guarantee across runs!)
        recon2 = reconcile_cross_provider_transactions(self.store, window_sec=180)
        self.assertEqual(recon2, {"reconciled": 0})

        rows = {r["dedup_hash"]: r for r in self.store.list_transactions(include_excluded=True)}
        self.assertEqual(rows["b_pref"]["reconciled_with_id"], rows["a_pref"]["id"])
        self.assertTrue(rows["b_pref"]["exclude_from_totals"])

        # Closest bank row matched the single wechat row; the further bank row did NOT
        self.assertEqual(rows["b_single_1"]["reconciled_with_id"], rows["w_single_1"]["id"])
        self.assertTrue(rows["b_single_1"]["exclude_from_totals"])
        self.assertIsNone(rows["b_single_2"]["reconciled_with_id"])
        self.assertFalse(rows["b_single_2"]["exclude_from_totals"])

        # Far, currency mismatch, and direct bank rows remain untouched
        self.assertIsNone(rows["b_far"]["reconciled_with_id"])
        self.assertIsNone(rows["b_usd"]["reconciled_with_id"])
        self.assertIsNone(rows["b_direct"]["reconciled_with_id"])

    def test_bank_csv_split_date_time_and_debit_credit_columns(self) -> None:
        bank_csv = "\n".join(
            [
                "中国工商银行账户交易明细",
                "卡号: 6222****9999",
                "币种: 人民币",
                "交易日期,交易时间,收入,支出,余额,交易类型,交易摘要,对方户名",
                "2026-12-05,12:00:30,,128.50,9871.50,快捷支付,财付通-微信支付,财付通",
                "2026-12-06,09:00:00,25000.00,,34871.50,代发工资,12月工资,某某科技有限公司",
                "2026-12-07,10:00:00,,500.00,34371.50,内部转账,本人账户转账,本人他行卡",
            ]
        )
        bank_path = self.tmp_path / "icbc_split.csv"
        bank_path.write_bytes(bank_csv.encode("gbk"))

        res = import_finance_file(self.store, bank_path, account_label="工行工资卡")
        self.assertEqual(res["provider"], "bank")
        self.assertEqual(res["parsed"], 3)
        self.assertEqual(res["inserted"], 3)

        all_tx = self.store.list_transactions(include_excluded=True)
        self.assertEqual(len(all_tx), 3)
        by_dir = {r["amount_cents"]: r for r in all_tx}

        self.assertEqual(by_dir[12850]["direction"], "out")
        self.assertEqual(by_dir[12850]["occurred_at"], "2026-12-05T12:00:30+08:00")
        self.assertEqual(by_dir[2500000]["direction"], "in")
        self.assertEqual(by_dir[2500000]["tx_nature"], "income")
        self.assertEqual(by_dir[50000]["tx_nature"], "internal_transfer")
        self.assertTrue(by_dir[50000]["exclude_from_totals"])

    def test_xlsx_bank_native_date_and_time_columns_reconcile_with_app_row(self) -> None:
        bank_xlsx = self.tmp_path / "bank_native_dates.xlsx"
        wb = openpyxl.Workbook()
        try:
            ws = wb.active
            assert ws is not None
            ws.append(["招商银行交易流水明细"])
            ws.append(["账号: 6225****1234"])
            ws.append(["交易日期", "交易时间", "收入", "支出", "余额", "对方户名", "交易摘要", "交易流水号"])
            # Row 1: native Excel date + native Excel time
            ws.append(
                [
                    date(2026, 12, 5),
                    time(12, 0, 30),
                    None,
                    128.50,
                    9871.50,
                    "财付通-微信支付",
                    "快捷支付",
                    "BK_XLSX_1",
                ]
            )
            # Row 2: native Excel midnight datetime + string time
            ws.append(
                [
                    datetime(2026, 12, 5, 0, 0, 0),
                    "14:15:45",
                    None,
                    66.00,
                    9805.50,
                    "支付宝-消费",
                    "快捷支付",
                    "BK_XLSX_2",
                ]
            )
            wb.save(bank_xlsx)
        finally:
            wb.close()

        wx_csv = "\n".join(
            [
                "微信支付账单明细",
                "----------------------微信支付账单明细列表--------------------",
                "交易时间,交易类型,交易对方,商品,收/支,金额(元),支付方式,当前状态,交易单号,商户单号,备注",
                "2026-12-05 12:00:05,商户消费,美团外卖,午餐,支出,¥128.50,招商银行储蓄卡,支付成功,WX_N1,M1,/",
            ]
        )
        ali_csv = "\n".join(
            [
                "支付宝交易记录明细查询",
                "---------------------------------",
                "交易时间,交易分类,交易对方,对方账号,商品说明,收/支,金额,收/付款方式,交易状态,交易订单号,商家订单号,备注",
                "2026-12-05 14:15:10,餐饮美食,盒马鲜生,hema@alipay.com,生鲜,支出,¥66.00,招商银行储蓄卡,交易成功,ALI_N2,M2,",
            ]
        )
        wx_path = self.tmp_path / "wx_native.csv"
        ali_path = self.tmp_path / "ali_native.csv"
        wx_path.write_bytes(wx_csv.encode("utf-8-sig"))
        ali_path.write_bytes(ali_csv.encode("utf-8-sig"))

        r_bank = import_finance_file(self.store, bank_xlsx, account_label="招行XLSX")
        self.assertEqual(r_bank["provider"], "bank")
        self.assertEqual(r_bank["inserted"], 2)

        r_wx = import_finance_file(self.store, wx_path, account_label="微信")
        self.assertEqual(r_wx["reconciled"], 1)

        r_ali = import_finance_file(self.store, ali_path, account_label="支付宝")
        self.assertEqual(r_ali["reconciled"], 1)

        all_tx = self.store.list_transactions(include_excluded=True)
        by_ext = {r["external_tx_id"]: r for r in all_tx}
        self.assertEqual(by_ext["BK_XLSX_1"]["occurred_at"], "2026-12-05T12:00:30+08:00")
        self.assertEqual(by_ext["BK_XLSX_2"]["occurred_at"], "2026-12-05T14:15:45+08:00")
        self.assertTrue(by_ext["BK_XLSX_1"]["exclude_from_totals"])
        self.assertEqual(by_ext["BK_XLSX_1"]["reconciled_with_id"], by_ext["WX_N1"]["id"])
        self.assertTrue(by_ext["BK_XLSX_2"]["exclude_from_totals"])
        self.assertEqual(by_ext["BK_XLSX_2"]["reconciled_with_id"], by_ext["ALI_N2"]["id"])

        totals = self.store.aggregate_transactions(direction="out", group_by="none")
        self.assertEqual(totals, [{"currency": "CNY", "group_key": "ALL", "tx_count": 2, "total_cents": 19450}])

    def test_custom_payment_rail_keywords_in_rules_yaml_governs_reconciliation(self) -> None:
        custom_rules_path = self.tmp_path / "custom_finance_rules.yaml"
        custom_rules_path.write_text(
            "payment_rail_keywords:\n  - \"快钱聚合代扣\"\n",
            encoding="utf-8",
        )

        bank_csv = "\n".join(
            [
                "招商银行交易流水明细",
                "交易时间,收/支,金额,币种,对方户名,交易摘要,交易流水号",
                "2026-12-12 12:00:30,支出,88.00,CNY,快钱聚合代扣-商户,快捷支付,BK_CUST_1",
                "2026-12-12 12:00:30,支出,99.00,CNY,网联清算,快捷支付,BK_CUST_2",
            ]
        )
        wx_csv = "\n".join(
            [
                "微信支付账单明细",
                "----------------------微信支付账单明细列表--------------------",
                "交易时间,交易类型,交易对方,商品,收/支,金额(元),支付方式,当前状态,交易单号,商户单号,备注",
                "2026-12-12 12:00:05,商户消费,精品咖啡馆,咖啡豆,支出,¥88.00,招商银行储蓄卡,支付成功,WX_CUST_1,MC1,/",
                "2026-12-12 12:00:05,商户消费,书店,技术书籍,支出,¥99.00,招商银行储蓄卡,支付成功,WX_CUST_2,MC2,/",
            ]
        )
        bank_path = self.tmp_path / "bank_custom_rail.csv"
        wx_path = self.tmp_path / "wx_custom_rail.csv"
        bank_path.write_bytes(bank_csv.encode("utf-8-sig"))
        wx_path.write_bytes(wx_csv.encode("utf-8-sig"))

        import_finance_file(
            self.store,
            bank_path,
            account_label="招行自定义",
            rules_path=custom_rules_path,
        )
        res_wx = import_finance_file(
            self.store,
            wx_path,
            account_label="微信自定义",
            rules_path=custom_rules_path,
        )
        # Only 快钱聚合代扣 matches custom payment_rail_keywords; 网联清算 does NOT!
        self.assertEqual(res_wx["reconciled"], 1)

        by_ext = {
            r["external_tx_id"]: r
            for r in self.store.list_transactions(include_excluded=True)
        }
        self.assertTrue(by_ext["BK_CUST_1"]["exclude_from_totals"])
        self.assertEqual(by_ext["BK_CUST_1"]["reconciled_with_id"], by_ext["WX_CUST_1"]["id"])
        self.assertFalse(by_ext["BK_CUST_2"]["exclude_from_totals"])
        self.assertIsNone(by_ext["BK_CUST_2"]["reconciled_with_id"])


if __name__ == "__main__":
    unittest.main()
