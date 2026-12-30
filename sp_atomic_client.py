# -*- coding: utf-8 -*-
"""/api/sp 原子接口 HTTP 客户端, 依赖仅 requests.

统一响应信封 {code, msg, data}, code=0 成功; 非 0 / 401 直接报错并透出服务端原文。
鉴权使用 X-API-Key 服务凭证; 限流与审计由服务端承担。

能力:
    get_item      实时 listing 详情(summaries/attributes/productTypes/issues 原样透传)
    modify_price  改价(仅更新 our_price, 异步生效)
    fetch_price   读取当前含税价; 指定 target 时有限次回查至新价生效
"""
import time
from urllib.parse import quote

import requests

import config as cfg


class AtomicClient:
    """SP 原子能力客户端: 查详情 / 改价 / 回查."""

    # ---------- 鉴权与响应解包 ----------
    def _headers(self) -> dict:
        assert cfg.BASE_URL, 'config.BASE_URL 未配置(需设置环境变量或 .env 中的 SP_BASE_URL)'
        assert cfg.API_KEY, 'config.API_KEY 未配置(需管理员签发的服务凭证)'
        return {'X-API-Key': cfg.API_KEY}

    @staticmethod
    def _unwrap(resp: requests.Response, action: str) -> dict:
        """解包响应信封: 401/非 0 报错透出原文, 成功返回 data."""
        assert resp.status_code != 401, \
            f'{action}: 401 鉴权失败(API_KEY 无效或已撤销)'
        body = resp.json()
        assert resp.status_code == 200 and body.get('code') == 0, \
            f'{action}: HTTP {resp.status_code} code={body.get("code")} ' \
            f'{str(body.get("msg"))[:160]}'
        return body['data']

    # ---------- 原子能力 ----------
    def get_item(self, shop_code: str, sku: str, marketplace_id: str) -> dict:
        """实时 listing 详情(只读): data.body 为平台原样响应.

        改价后的价格/状态/被拒原因回查同样使用本方法。
        SKU 必须 URL 编码再拼路径: 含 '#'(如 #325)时不编码会被当 fragment 丢弃,
        请求实际打到 /api/sp/listings/ 空路径, 服务端回 404 {"detail":"Not Found"}。
        """
        url = f'{cfg.BASE_URL}/api/sp/listings/{quote(sku, safe="")}'
        params = {'shop_code': shop_code,
                  'marketplace_id': marketplace_id}
        resp = requests.get(url, params=params, headers=self._headers(),
                            timeout=cfg.HTTP_TIMEOUT)
        print("resp:", resp)
        return self._unwrap(resp, f'查详情 {sku}')

    def modify_price(self, shop_code: str, sku: str, marketplace_id: str,
                     new_price: float, confirm: bool = True) -> dict:
        """改价(写操作, 异步生效): 仅更新 our_price, offer 其余字段保持不变.

        返回的 submissionId 仅作受理回执, 生效结果以回查为准。
        """
        url = f'{cfg.BASE_URL}/api/sp/price'
        payload = {'shop_code': shop_code,
                   'marketplace_id': marketplace_id,
                   'sku': sku, 'new_price': new_price,
                   'confirm': confirm}
        resp = requests.post(url, json=payload, headers=self._headers(),
                             timeout=cfg.HTTP_TIMEOUT)
        print("resp:", resp)
        return self._unwrap(resp, f'改价 {sku}')

    # ---------- 价格读取与回查 ----------
    @staticmethod
    def _pick_b2c_block(blocks: list, marketplace_id: str):
        """选 B2C 报价块: audience ∈ (ALL, B2C) 且站点匹配(缺站点视同本站).

        平台不保证块序(B2B 可能排前): 实测 W-TD3045GN-1-b 的
        purchasable_offer[0]=B2B(24.94)、[1]=ALL(B2C), 盲[0]会读错买家价;
        与后端 sp_atomic_api._pick_b2c_block 同口径。选不到返回 None。
        """
        for b in blocks or []:
            if not isinstance(b, dict):
                continue
            aud = str(b.get('audience') or 'ALL').strip().upper()
            if aud not in ('ALL', 'B2C'):
                continue
            if b.get('marketplace_id') not in (None, '', marketplace_id):
                continue
            return b
        return None

    def fetch_price(self, shop_code: str, sku: str, marketplace_id: str,
                    target: float = None,
                    tries: int = 3, gap: float = 2.0) -> tuple:
        """读取当前 B2C 含税价(audience=ALL/B2C 块), 返回 (price, body).

        target=None 时单次读取; 指定 target 时按 tries/gap 有限次回查,
        新价生效即返回, 超限则返回最后一次读到的价格。
        """
        # 初始化返回值
        body, price = {}, None

        # 普通查询只查一次，回查按照指定次数查询
        tries = tries if target is not None else 1

        # 最多执行 tries 次
        for attempt in range(tries):

            # 第一次立即查询，后续查询之前等待 gap 秒
            if attempt:
                time.sleep(gap)

            # 请求刊登系统获取商品信息
            body = self.get_item(shop_code, sku, marketplace_id)['body']

            # 从商品信息中提取报价数据
            blocks = (body.get('attributes') or {}).get('purchasable_offer') or []

            # 选择 B2C 报价块
            offer = self._pick_b2c_block(blocks, marketplace_id) or {}

            # 获取价格计划
            schedule = ((offer.get('our_price') or [{}])[0].get('schedule')
                        or [{}])[0]

            # 获取当前含税价格
            price = schedule.get('value_with_tax')

            # 如果是普通查询，直接结束循环
            if target is None:
                break

            print(f'回查{attempt + 1} our_price =', price)

            # 如果当前价格已经等于目标价格，提前结束循环
            if price == target:
                break

        # 返回最后一次查询的价格和响应数据
        return price, body

