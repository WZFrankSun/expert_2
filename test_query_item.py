# -*- coding: utf-8 -*-
"""查详情示例(只读): 鉴权 -> 实时 listing 详情 -> 输出状态/现价/issues.

运行: python test_query_item.py
"""
import config as cfg
from sp_atomic_client import AtomicClient

# ---- 示例参数 ----
SHOP_CODE = cfg.SHOPS["H1-A1"]
SKU = 'GZS1188sd7'
MARKETPLACE_ID = cfg.MARKETPLACES['FR']

client = AtomicClient()


# ---------- T1 鉴权 ----------
def check_auth():
    """校验服务凭证已配置."""
    headers = client._headers()
    assert headers.get('X-API-Key'), 'T1: 未取到服务凭证'
    print('T1 鉴权 OK')


# ---------- T2 实时详情 ----------
def fetch_listing() -> tuple:
    """读取实时详情, 返回 (price, body)."""
    return client.fetch_price(SHOP_CODE, SKU, MARKETPLACE_ID)


def report_listing(price, body: dict):
    """输出状态/现价/issues 摘要."""
    summary = (body.get('summaries') or [{}])[0]
    issues = body.get('issues') or []
    errors = [i for i in issues if i.get('severity') == 'ERROR']
    print('T2 详情 OK', SKU,
          '| status:', summary.get('status'),
          '| productType:', summary.get('productType'),
          '| 现价:', price)
    print('  issues:', len(issues), '条, 其中 ERROR:', len(errors))
    for i in errors[:3]:
        print('   ', i.get('code'), str(i.get('message'))[:100])
    assert price is not None, 'listing 无 purchasable_offer(不可售/未建价)'


def main():
    check_auth()
    price, body = fetch_listing()
    print("price:", price)
    print("body:", body)
    report_listing(price, body)
    print('2/2 PASS')


if __name__ == '__main__':
    main()
