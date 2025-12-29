#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Alpha Prod Correlation 批量处理脚本

功能：
1. 筛选 Sharpe > 1.58 且通过 9 项 IS 检测的 Alpha
2. 计算每个 Alpha 的 Prod Correlation
3. 使用 Prod Correlation 的 max 值命名 Alpha（如 0.58 -> "058"）
4. Prod Correlation < 0.60 的 Alpha 标记颜色
5. 处理最近的 100 个符合条件的 Alpha
6. 每处理 30 个 Alpha 等待 30 分钟（限流机制）

作者：AI Assistant
日期：2025-12-29
"""

import json
import os
import time
import requests
import base64
import logging
from pathlib import Path
from datetime import datetime, timedelta

# ==================== 配置日志 ====================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('process_alpha_correlation.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ==================== 配置参数 ====================
CONFIG_FILE = "user_config.json"
BASE_URL = "https://api.worldquantbrain.com"

# 筛选条件
MIN_SHARPE = 1.58              # 最低 Sharpe 值
MIN_PASS_COUNT = 9             # IS 检测最低通过数
MAX_ALPHA_COUNT = 100          # 最多处理的 Alpha 数量

# 颜色标记阈值
COLOR_THRESHOLD = 0.60         # 低于此值标记颜色
MARK_COLOR = "PURPLE"          # 标记使用的颜色 (可选: RED, ORANGE, YELLOW, GREEN, BLUE, PURPLE, PINK, GREY)


class BrainAPIClient:
    """WorldQuant BRAIN API 客户端"""
    
    def __init__(self):
        self.session = requests.Session()
        # 注意：Prod Correlation API 响应较慢，需要较长超时时间
        # 默认超时设为 120 秒，具体请求可覆盖此设置
        self.default_timeout = 120
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        })
        self.authenticated = False
        
        # Prod Correlation API 失败计数器（用于限流控制）
        self.prod_corr_fail_count = 0
        self.prod_corr_fail_limit = 6           # 每 5 次请求失败就休息
        self.prod_corr_rest_seconds = 1200      # 休息 20 分钟 = 1200 秒
    
    def load_credentials(self):
        """从配置文件加载凭据"""
        config_path = Path(CONFIG_FILE)
        if not config_path.exists():
            # 尝试在脚本所在目录查找
            script_dir = Path(__file__).resolve().parent
            config_path = script_dir / CONFIG_FILE
        
        if config_path.exists():
            with open(config_path, 'r', encoding='utf-8') as f:
                config = json.load(f)
                creds = config.get('credentials', {})
                return creds.get('email'), creds.get('password')
        return None, None
    
    def authenticate(self):
        """认证登录"""
        email, password = self.load_credentials()
        if not email or not password:
            logger.error("未找到凭据，请检查 user_config.json 文件")
            return False
        
        logger.info(f"正在使用账户 {email} 登录...")
        
        credentials = f"{email}:{password}"
        encoded_credentials = base64.b64encode(credentials.encode()).decode()
        
        headers = {'Authorization': f'Basic {encoded_credentials}'}
        
        try:
            response = self.session.post(f"{BASE_URL}/authentication", headers=headers)
            if response.status_code == 201:
                logger.info("✅ 登录成功！")
                self.authenticated = True
                return True
            else:
                logger.error(f"❌ 登录失败: {response.status_code} - {response.text}")
                return False
        except Exception as e:
            logger.error(f"❌ 登录异常: {e}")
            return False
    
    def get_user_alphas(self, limit=50, offset=0, stage="IS"):
        """获取用户的 Alpha 列表"""
        url = f"{BASE_URL}/users/self/alphas"
        params = {
            'limit': limit,
            'offset': offset,
            'stage': stage,
            'order': '-dateCreated'  # 按创建日期降序（最新的在前）
        }
        
        try:
            response = self.session.get(url, params=params)
            if response.status_code == 200:
                return response.json()
            else:
                logger.error(f"获取 Alpha 列表失败: {response.status_code}")
                return None
        except Exception as e:
            logger.error(f"获取 Alpha 列表异常: {e}")
            return None
    
    def _on_prod_corr_request_failed(self):
        """
        当 Prod Correlation 请求失败时调用
        
        每 5 次请求失败就休息 20 分钟
        """
        self.prod_corr_fail_count += 1
        
        logger.info(f"    [失败计数: {self.prod_corr_fail_count}/{self.prod_corr_fail_limit}]")
        
        if self.prod_corr_fail_count >= self.prod_corr_fail_limit:
            wait_until = datetime.now() + timedelta(seconds=self.prod_corr_rest_seconds)
            logger.info(f"\n⏸️  已连续失败 {self.prod_corr_fail_count} 次，触发限流保护")
            logger.info(f"   休息 {self.prod_corr_rest_seconds // 60} 分钟，预计恢复时间: {wait_until.strftime('%H:%M:%S')}\n")
            time.sleep(self.prod_corr_rest_seconds)
            self.prod_corr_fail_count = 0
            logger.info("▶️  休息完毕，继续处理...\n")
    
    def _on_prod_corr_request_success(self):
        """当 Prod Correlation 请求成功时重置失败计数"""
        self.prod_corr_fail_count = 0
    
    def get_prod_correlation(self, alpha_id, timeout=120):
        """
        获取 Alpha 的 Production Correlation
        
        注意：
        - 此 API 响应较慢，通常需要 10-20 秒，有时更长
        - 失败后会无限重试，每次失败等待 30 秒
        - 每 5 次请求失败就休息 20 分钟
        
        Args:
            alpha_id: Alpha ID
            timeout: 单次请求超时时间（默认120秒）
        
        Returns:
            max_corr: 最大相关性值（一定会返回成功结果）
        """
        url = f"{BASE_URL}/alphas/{alpha_id}/correlations/prod"
        attempt = 0
        retry_wait = 15  # 失败后等待 30 秒
        
        while True:
            attempt += 1
            
            try:
                logger.info(f"    ⏳ 正在获取 Prod Correlation (尝试 {attempt})，请等待...")
                
                # 使用较长的超时时间，因为此 API 响应较慢
                response = self.session.get(url, timeout=timeout)
                
                if response.status_code == 200:
                    text = (response.text or "").strip()
                    if not text:
                        logger.warning(f"Alpha {alpha_id}: 空响应 (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                        self._on_prod_corr_request_failed()
                        time.sleep(retry_wait)
                        continue
                    
                    data = response.json()
                    
                    # 解析 max correlation
                    max_corr = self._extract_max_correlation(data)
                    logger.info(f"    ✅ 获取成功 (尝试 {attempt} 次)")
                    self._on_prod_corr_request_success()
                    return max_corr
                    
                elif response.status_code == 429:
                    # 限流
                    logger.warning(f"Alpha {alpha_id}: API 限流 (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                    self._on_prod_corr_request_failed()
                    time.sleep(retry_wait)
                    continue
                    
                elif response.status_code == 504 or response.status_code == 502:
                    # 网关超时
                    logger.warning(f"Alpha {alpha_id}: 网关超时 ({response.status_code}) (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                    self._on_prod_corr_request_failed()
                    time.sleep(retry_wait)
                    continue
                    
                else:
                    logger.error(f"Alpha {alpha_id}: 获取相关性失败 ({response.status_code}) (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                    self._on_prod_corr_request_failed()
                    time.sleep(retry_wait)
                    continue
                    
            except requests.exceptions.Timeout:
                logger.warning(f"Alpha {alpha_id}: 请求超时 (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                self._on_prod_corr_request_failed()
                time.sleep(retry_wait)
                continue
                
            except requests.exceptions.ConnectionError:
                logger.warning(f"Alpha {alpha_id}: 连接错误 (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                self._on_prod_corr_request_failed()
                time.sleep(retry_wait)
                continue
                
            except Exception as e:
                logger.error(f"Alpha {alpha_id}: 获取相关性异常 - {e} (尝试 {attempt})，等待 {retry_wait} 秒后重试...")
                time.sleep(retry_wait)
                continue
    
    def _extract_max_correlation(self, data):
        """从响应数据中提取最大相关性值"""
        if not data:
            return 0.0
        
        # 尝试从 schema.max 获取
        if isinstance(data, dict):
            schema = data.get('schema', {})
            if isinstance(schema, dict) and 'max' in schema:
                return float(schema['max'])
            
            # 尝试从顶层 max 获取
            if 'max' in data:
                return float(data['max'])
            
            # 尝试从 records 计算
            records = data.get('records', [])
            if isinstance(records, list) and records:
                correlations = []
                for record in records:
                    if isinstance(record, dict) and 'correlation' in record:
                        correlations.append(abs(float(record['correlation'])))
                    elif isinstance(record, (list, tuple)) and len(record) > 1:
                        correlations.append(abs(float(record[1])))
                if correlations:
                    return max(correlations)
        
        return 0.0
    
    def set_alpha_properties(self, alpha_id, name=None, color=None):
        """设置 Alpha 属性"""
        url = f"{BASE_URL}/alphas/{alpha_id}"
        
        data = {}
        if name is not None:
            data['name'] = name
        if color is not None:
            data['color'] = color
        
        if not data:
            return True
        
        try:
            response = self.session.patch(url, json=data)
            if response.status_code == 200:
                return True
            else:
                logger.error(f"Alpha {alpha_id}: 设置属性失败 ({response.status_code}) - {response.text}")
                return False
        except Exception as e:
            logger.error(f"Alpha {alpha_id}: 设置属性异常 - {e}")
            return False


def check_alpha_passes_is_checks(alpha, min_pass_count=9):
    """检查 Alpha 是否通过足够的 IS 检测"""
    alpha_is = alpha.get('is', {})
    checks = alpha_is.get('checks', [])
    
    # 统计通过的检测数量
    pass_count = sum(1 for check in checks if check.get('result') == 'PASS')
    
    return pass_count >= min_pass_count


def is_alpha_unprocessed(alpha):
    """
    检查 Alpha 是否未处理过（名称为空或 None）
    
    已处理的 Alpha 会被命名为相关性值（如 "058"），
    未处理的 Alpha 名称为 None 或空字符串
    """
    name = alpha.get('name')
    # 名称为 None、空字符串、或者不存在，视为未处理
    return name is None or name == "" or name.strip() == ""


def filter_qualified_alphas(client, max_count=100):
    """筛选符合条件的 Alpha（只选取未命名/anonymous 的 Alpha）"""
    qualified_alphas = []
    offset = 0
    batch_size = 50
    skipped_named = 0  # 记录跳过的已命名 Alpha 数量
    
    logger.info(f"开始筛选 Alpha (Sharpe > {MIN_SHARPE}, IS检测通过 >= {MIN_PASS_COUNT}, 仅未命名)...")
    
    while len(qualified_alphas) < max_count:
        data = client.get_user_alphas(limit=batch_size, offset=offset, stage="IS")
        
        if not data:
            break
        
        alphas = data.get('results', [])
        if not alphas:
            logger.info("没有更多 Alpha 可获取")
            break
        
        for alpha in alphas:
            if len(qualified_alphas) >= max_count:
                break
            
            alpha_id = alpha.get('id')
            alpha_name = alpha.get('name')
            alpha_is = alpha.get('is', {})
            sharpe = alpha_is.get('sharpe', 0)
            
            # 检查是否已命名（跳过已处理的 Alpha）
            if not is_alpha_unprocessed(alpha):
                skipped_named += 1
                logger.debug(f"跳过已命名的 Alpha: {alpha_id} (name='{alpha_name}')")
                continue
            
            # 检查 Sharpe 条件
            if sharpe <= MIN_SHARPE:
                continue
            
            # 检查 IS 检测通过数
            if not check_alpha_passes_is_checks(alpha, MIN_PASS_COUNT):
                continue
            
            qualified_alphas.append(alpha)
            logger.info(f"✓ 找到符合条件的 Alpha: {alpha_id} (Sharpe={sharpe:.2f}, 未命名)")
        
        offset += batch_size
        
        # 检查是否还有更多数据
        if len(alphas) < batch_size:
            break
    
    logger.info(f"共找到 {len(qualified_alphas)} 个符合条件的未命名 Alpha")
    if skipped_named > 0:
        logger.info(f"跳过了 {skipped_named} 个已命名（已处理）的 Alpha")
    return qualified_alphas


def format_correlation_name(max_corr):
    """将相关性值格式化为名称 (如 0.58 -> "058")"""
    # 取绝对值，乘以100，取整数部分
    value = int(abs(max_corr) * 100)
    return f"{value:03d}"


def process_alphas(client, alphas):
    """处理 Alpha 列表"""
    total = len(alphas)
    processed = 0
    
    results = {
        'success': [],
        'failed': [],
        'low_correlation': []  # 相关性低于阈值的
    }
    
    logger.info(f"\n{'='*60}")
    logger.info(f"开始处理 {total} 个 Alpha...")
    logger.info(f"限流设置: 每 5 次请求失败休息 20 分钟")
    logger.info(f"{'='*60}\n")
    
    for i, alpha in enumerate(alphas):
        alpha_id = alpha.get('id')
        alpha_sharpe = alpha.get('is', {}).get('sharpe', 0)
        
        logger.info(f"[{i+1}/{total}] 处理 Alpha: {alpha_id} (Sharpe={alpha_sharpe:.2f})")
        
        # 获取 Prod Correlation（会一直重试直到成功）
        max_corr = client.get_prod_correlation(alpha_id)
        
        # 生成新名称
        new_name = format_correlation_name(max_corr)
        
        # 确定是否需要标记颜色
        color = None
        if max_corr < COLOR_THRESHOLD:
            color = MARK_COLOR
            results['low_correlation'].append({'id': alpha_id, 'correlation': max_corr})
        
        # 设置属性
        success = client.set_alpha_properties(alpha_id, name=new_name, color=color)
        
        if success:
            color_info = f", 标记颜色: {color}" if color else ""
            logger.info(f"    ✅ Prod Correlation: {max_corr:.4f} -> 重命名为 '{new_name}'{color_info}")
            results['success'].append({
                'id': alpha_id,
                'correlation': max_corr,
                'name': new_name,
                'color': color
            })
        else:
            logger.error(f"    ❌ 设置属性失败")
            results['failed'].append({'id': alpha_id, 'reason': '设置属性失败'})
        
        processed += 1
        
        # 短暂延迟避免请求过快
        time.sleep(1)
    
    return results


def print_summary(results):
    """打印处理结果摘要"""
    logger.info(f"\n{'='*60}")
    logger.info("处理完成！结果摘要:")
    logger.info(f"{'='*60}")
    logger.info(f"✅ 成功处理: {len(results['success'])} 个")
    logger.info(f"❌ 处理失败: {len(results['failed'])} 个")
    logger.info(f"🟣 低相关性标记: {len(results['low_correlation'])} 个 (< {COLOR_THRESHOLD})")
    
    if results['success']:
        logger.info(f"\n成功处理的 Alpha:")
        for item in results['success']:
            color_info = f" [{item['color']}]" if item['color'] else ""
            logger.info(f"  - {item['id']}: Corr={item['correlation']:.4f} -> '{item['name']}'{color_info}")
    
    if results['failed']:
        logger.info(f"\n处理失败的 Alpha:")
        for item in results['failed']:
            logger.info(f"  - {item['id']}: {item['reason']}")
    
    # 保存结果到文件
    result_file = f"alpha_correlation_results_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(result_file, 'w', encoding='utf-8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    logger.info(f"\n结果已保存到: {result_file}")


def main():
    """主函数"""
    logger.info("="*60)
    logger.info("Alpha Prod Correlation 批量处理脚本")
    logger.info(f"开始时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("="*60)
    
    # 创建客户端
    client = BrainAPIClient()
    
    # 认证
    if not client.authenticate():
        logger.error("认证失败，退出程序")
        return
    
    # 筛选符合条件的 Alpha
    qualified_alphas = filter_qualified_alphas(client, max_count=MAX_ALPHA_COUNT)
    
    if not qualified_alphas:
        logger.info("未找到符合条件的 Alpha")
        return
    
    # 处理 Alpha
    results = process_alphas(client, qualified_alphas)
    
    # 打印摘要
    print_summary(results)
    
    logger.info(f"\n完成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")


if __name__ == "__main__":
    main()

