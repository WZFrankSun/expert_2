# -*- coding: utf-8 -*-
"""改价闭环示例: P1 读价(只读) -> P2 提交改价(写操作) -> P3 有限次回查.

TO_STEP 控制执行深度: 1=仅读价(默认) 2=提交改价 3=回查确认。
改价异步生效, submissionId 仅作受理回执, 生效/被拒以回查判定。
运行: python test_modify_price.py
"""
import config as cfg
from sp_atomic_client import AtomicClient

# ---- 示例参数 ----
SHOP_CODE = cfg.SHOPS["H1-A1"]
SKU = 'W-MB6151WS-1E'
PRODUCT_TYPE = 'MAKEUP_VANITY'
MARKETPLACE_ID = cfg.MARKETPLACES['DE']

NEW_PRICE = 169.99
# 执行深度: 1=仅读价 2=提交改价 3=回查确认
TO_STEP = 1
# 回查次数与间隔(秒)
POLL_TRIES = 1
POLL_GAP = 2.0

client = AtomicClient()


# ---------- 流水线三步(前步产出经 ctx 传后步) ----------
def step1(ctx: dict) -> dict:
    """P1 读取当前价(只读)."""
    old_price, _ = client.fetch_price(SHOP_CODE, SKU, MARKETPLACE_ID)
    print('P1 改价前 our_price =', old_price)
    assert old_price is not None, 'listing 无 purchasable_offer, 无法改价'
    return {'old_price': old_price}


def step2(ctx: dict) -> dict:
    """P2 提交改价(仅更新 our_price)."""
    data = client.modify_price(SHOP_CODE, SKU, MARKETPLACE_ID,
                               NEW_PRICE, confirm=True)
    print('P2 改价受理', '| status =', data.get('status'),
          '| submissionId =', data.get('submissionId'),
          '| issues =', len(data.get('issues') or []))
    return {'patch_body': data}


def step3(ctx: dict) -> dict:
    """P3 有限次回查, 确认新价生效."""
    new_price, body = client.fetch_price(SHOP_CODE, SKU, MARKETPLACE_ID,
                                         target=NEW_PRICE,
                                         tries=POLL_TRIES, gap=POLL_GAP)
    summary = (body.get('summaries') or [{}])[0]
    print('summaries status =', summary.get('status'))
    assert new_price == NEW_PRICE, \
        f'P3 改价未生效: {new_price} != {NEW_PRICE}'
    print(f'OK 改价链路验证通过: {ctx["old_price"]} -> {new_price}')
    return {'new_price': new_price}


PIPELINE = [
    ('P1 读价', step1),
    ('P2 改价', step2),
    ('P3 回查', step3),
]


def main():
    """按 TO_STEP 执行流水线前 N 步."""
    assert 1 <= TO_STEP <= len(PIPELINE), f'TO_STEP 越界: {TO_STEP}'
    steps = PIPELINE[:TO_STEP]
    ctx = {}
    for name, fn in steps:
        print(f'--- {name} ---')
        ctx.update(fn(ctx))
    print(f'OK pipeline 运行 {len(steps)}/{len(PIPELINE)} 步')


if __name__ == '__main__':
    main()
