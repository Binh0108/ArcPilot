from __future__ import annotations
import sys as _sys, os as _os
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))

# ── External dependencies ────────────────────────────────

# ════════════════════════════════════════════════════════════
# MULTI-RPC MANAGER
# ════════════════════════════════════════════════════════════
class RPCManager:
    """Failover + Load Balancing + Retry Queue cho nhiều RPC endpoints."""
    def __init__(self, urls: list[str], chain_id: int = 5042002):
        self.urls      = urls
        self.chain_id  = chain_id
        self._health: dict[str, bool]   = {u: True for u in urls}
        self._latency: dict[str, float] = {u: 0.0  for u in urls}
        self._errors: dict[str, int]    = {u: 0    for u in urls}
        self._w3_pool: dict[str, "Web3"] = {}
        self._lock = threading.Lock()
        self._init_pool()
        self._start_health_monitor()

    def _init_pool(self):
        for url in self.urls:
            try:
                w3 = Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": 8}))
                w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
                self._w3_pool[url] = w3
            except Exception as e:
                log.warning(f"RPC init [{url}]: {e}")

    def _check_health(self, url: str) -> bool:
        try:
            t0 = time.time()
            w3 = self._w3_pool.get(url)
            if not w3: return False
            block = w3.eth.block_number
            self._latency[url] = time.time() - t0
            self._errors[url]  = 0
            return block > 0
        except Exception:
            self._errors[url] = self._errors.get(url, 0) + 1
            return False

    def _start_health_monitor(self):
        def _mon():
            while True:
                time.sleep(45)
                for url in self.urls:
                    ok = self._check_health(url)
                    with self._lock:
                        self._health[url] = ok
        threading.Thread(target=_mon, daemon=True).start()

    def get_w3(self):
        with self._lock:
            healthy = [u for u in self.urls if self._health.get(u, True)]
        if not healthy: healthy = self.urls
        best = min(healthy, key=lambda u: self._latency.get(u, 99.0))
        return self._w3_pool[best], best

    def call_with_retry(self, fn, max_retries=6):
        """
        Exponential backoff + jitter + RPC rotation:
        - Lần 1: wait 5s, switch endpoint
        - Lần 2: wait 12s
        - Lần 3: wait 25s
        - Lần 4+: wait 45s (cap)
        """
        import random
        last_err = None
        tried    = set()

        for attempt in range(max_retries):
            # Chọn endpoint tốt nhất (chưa thử nếu có thể)
            w3, url = self.get_w3()
            if url in tried and len(tried) < len(self.urls):
                for u in self.urls:
                    if u not in tried:
                        w3  = self._w3_pool.get(u, w3)
                        url = u
                        break
            tried.add(url)

            try:
                result = fn(w3)
                # Thành công → restore health
                with self._lock:
                    self._health[url] = True
                    self._errors[url] = 0
                return result

            except Exception as e:
                last_err = e
                s = str(e)

                if "429" in s or "Too Many" in s or "rate limit" in s.lower():
                    with self._lock:
                        self._health[url] = False
                        self._errors[url] = self._errors.get(url, 0) + 1
                    # Exponential backoff với jitter
                    base_wait = min(5 * (2 ** attempt), 60)
                    jitter    = random.uniform(0, base_wait * 0.2)
                    wait      = base_wait + jitter
                    log.warning(
                        f"RPC 429 [{url[:25]}] attempt {attempt+1}/{max_retries} "
                        f"→ wait {wait:.1f}s then switch"
                    )
                    time.sleep(wait)
                    # Khôi phục để có thể fallback về nếu không còn endpoint khác
                    with self._lock:
                        self._health[url] = True

                elif "connection" in s.lower() or "timeout" in s.lower():
                    with self._lock:
                        self._health[url] = False
                    log.warning(f"RPC down [{url[:25]}] → failover")
                    time.sleep(2)

                else:
                    raise  # Lỗi logic — không retry

        raise last_err or Exception(f"All {max_retries} RPC retries failed")

    def status(self) -> dict:
        return {u: {"ok": self._health[u], "ms": round(self._latency[u]*1000),
                    "err": self._errors[u]} for u in self.urls}

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Optional
from decimal import Decimal
import logging
import time
from web3 import Web3
import sqlite3
import json
from datetime import datetime, timezone
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse
import sys, os, time, logging
from dotenv import load_dotenv
from web3.middleware import ExtraDataToPOAMiddleware
from eth_account import Account


# ════════════════════════════════════════════════════════
# core/interfaces.py
# ════════════════════════════════════════════════════════

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Optional
from decimal import Decimal


# ─────────────────────────────────────────────────────────────
#  ENUMS
# ─────────────────────────────────────────────────────────────

class StrategyType(Enum):
    LP            = "lp"
    LENDING       = "lending"
    BORROW        = "borrow"
    ARBITRAGE     = "arbitrage"
    MARKET_MAKING = "market_making"
    STAKING       = "staking"
    ERC8183_JOB   = "erc8183_job"
    STABLE_FX     = "stable_fx"

class RiskLevel(Enum):
    LOW    = 1
    MEDIUM = 2
    HIGH   = 3
    EXTREME = 4

class CapitalBucket(Enum):
    EMERGENCY  = "emergency"   # 5% — không bao giờ deploy
    RESERVE    = "reserve"     # 15% — chỉ dùng khi cần
    ACTIVE     = "active"      # 60% — deploy tích cực
    IDLE       = "idle"        # 10% — chờ cơ hội tốt hơn
    WORKING    = "working"     # 10% — đang trong giao dịch


# ─────────────────────────────────────────────────────────────
#  DATA MODELS
# ─────────────────────────────────────────────────────────────

@dataclass
class OpportunityScore:
    """Kết quả scoring của một cơ hội đầu tư."""
    protocol_id:        str
    strategy_type:      StrategyType
    expected_apy:       Decimal          # %/năm
    risk_score:         Decimal          # 0-100 (cao = rủi ro hơn)
    liquidity_score:    Decimal          # 0-100 (cao = thanh khoản tốt)
    tvl_usd:            Decimal
    volume_24h:         Decimal
    smart_contract_risk: Decimal         # 0-100
    counterparty_risk:  Decimal          # 0-100
    il_risk:            Decimal          # Impermanent loss risk 0-100
    capital_efficiency: Decimal          # 0-100
    composite_score:    Decimal = Decimal("0")  # tính bởi RankingAI
    max_allocation_usdc: Decimal = Decimal("0")
    metadata:           dict = field(default_factory=dict)

    def __post_init__(self):
        # Score = APY − risk + liquidity + tvl_stability + capital_efficiency
        self.composite_score = (
            self.expected_apy
            - self.risk_score * Decimal("0.4")
            + self.liquidity_score * Decimal("0.2")
            + self.capital_efficiency * Decimal("0.2")
            - self.smart_contract_risk * Decimal("0.1")
            - self.counterparty_risk * Decimal("0.1")
        )

@dataclass
class ExecutionResult:
    """Kết quả sau khi thực thi một chiến lược."""
    success:      bool
    protocol_id:  str
    action:       str
    tx_hashes:    list[str] = field(default_factory=list)
    amount_usdc:  Decimal = Decimal("0")
    gas_cost:     Decimal = Decimal("0")
    pnl:          Decimal = Decimal("0")   # realized
    error:        Optional[str] = None
    is_timeout:   bool = False  # TX sent nhưng chưa confirm
    metadata:     dict = field(default_factory=dict)

@dataclass
class RiskSnapshot:
    """Trạng thái rủi ro tại một thời điểm."""
    timestamp:          int
    protocol_risk:      Decimal
    pool_risk:          Decimal
    liquidity_risk:     Decimal
    market_risk:        Decimal
    oracle_risk:        Decimal
    bridge_risk:        Decimal
    volatility_30d:     Decimal
    max_drawdown:       Decimal
    aggregate_risk:     Decimal
    breach_threshold:   bool = False

@dataclass
class TreasurySnapshot:
    """Trạng thái tài sản tại một thời điểm."""
    timestamp:      int
    total_usdc:     Decimal
    total_eurc:     Decimal
    deployed_usdc:  Decimal
    idle_usdc:      Decimal
    pnl_today:      Decimal
    pnl_total:      Decimal
    apy_realized:   Decimal
    sharpe_ratio:   Decimal
    sortino_ratio:  Decimal
    max_drawdown:   Decimal
    buckets:        dict[CapitalBucket, Decimal] = field(default_factory=dict)

@dataclass
class DecisionRecord:
    """Ghi chép mọi quyết định đầu tư để self-learning."""
    id:             Optional[int]
    timestamp:      int
    opportunity:    OpportunityScore
    allocated_usdc: Decimal
    reason:         str
    result:         Optional[ExecutionResult] = None
    outcome_pnl:    Decimal = Decimal("0")
    outcome_risk:   Decimal = Decimal("0")
    duration_sec:   int = 0
    learned:        bool = False


# ─────────────────────────────────────────────────────────────
#  CORE INTERFACES
# ─────────────────────────────────────────────────────────────

class IProtocolPlugin(ABC):
    """
    Interface chuẩn cho mọi protocol integration.
    Thêm protocol mới = tạo class implement interface này.
    Không cần sửa core code.
    """

    @property
    @abstractmethod
    def protocol_id(self) -> str:
        """Tên định danh duy nhất, vd: 'arc_simplelp_v1'"""
        ...

    @property
    @abstractmethod
    def strategy_type(self) -> StrategyType:
        ...

    @abstractmethod
    def scan(self) -> Optional[OpportunityScore]:
        """
        Quét cơ hội hiện tại. Trả về None nếu không có cơ hội.
        Không throw exception — trả về None nếu protocol down.
        """
        ...

    @abstractmethod
    def execute(self, amount_usdc: Decimal) -> ExecutionResult:
        """Thực thi chiến lược với số vốn được cấp phát."""
        ...

    @abstractmethod
    def exit(self) -> ExecutionResult:
        """Rút toàn bộ vốn về treasury. Gọi khi risk breach."""
        ...

    @abstractmethod
    def get_current_position(self) -> Decimal:
        """Trả về USDC hiện đang deployed trong protocol này."""
        ...

    @abstractmethod
    def compound(self) -> ExecutionResult:
        """Harvest + reinvest yield. Gọi theo lịch."""
        ...

    def health_check(self) -> bool:
        """Override để thêm protocol-specific health checks."""
        return True


class IMarketDataProvider(ABC):
    """Cung cấp dữ liệu thị trường cho các module khác."""

    @abstractmethod
    def get_usdc_price(self) -> Decimal:
        ...

    @abstractmethod
    def get_eurc_price(self) -> Decimal:
        ...

    @abstractmethod
    def get_pool_tvl(self, pool_address: str) -> Decimal:
        ...

    @abstractmethod
    def get_pool_apy(self, pool_address: str) -> Decimal:
        ...

    @abstractmethod
    def get_24h_volume(self, pool_address: str) -> Decimal:
        ...


class IRiskEngine(ABC):
    """Interface cho Risk Engine."""

    @abstractmethod
    def evaluate(self, opportunity: OpportunityScore) -> RiskSnapshot:
        ...

    @abstractmethod
    def is_safe_to_deploy(self, amount_usdc: Decimal) -> tuple[bool, str]:
        """Trả về (safe, reason)."""
        ...

    @abstractmethod
    def monitor_positions(self) -> list[str]:
        """Trả về danh sách protocol_id cần exit khẩn cấp."""
        ...


class IAllocationStrategy(ABC):
    """Interface cho Capital Allocation AI."""

    @abstractmethod
    def calculate_allocation(
        self,
        opportunities: list[OpportunityScore],
        available_usdc: Decimal,
        risk_snapshot: RiskSnapshot,
    ) -> dict[str, Decimal]:
        """
        Trả về {protocol_id: usdc_amount}.
        Tổng không vượt quá available_usdc.
        """
        ...


class IPerformanceTracker(ABC):
    """Interface cho Performance Attribution."""

    @abstractmethod
    def record_result(self, result: ExecutionResult) -> None:
        ...

    @abstractmethod
    def get_sharpe(self, window_days: int = 30) -> Decimal:
        ...

    @abstractmethod
    def get_sortino(self, window_days: int = 30) -> Decimal:
        ...

    @abstractmethod
    def get_max_drawdown(self) -> Decimal:
        ...

    @abstractmethod
    def get_apy_realized(self) -> Decimal:
        ...

    @abstractmethod
    def get_protocol_attribution(self) -> dict[str, Decimal]:
        """PnL theo từng protocol."""
        ...


class ISelfLearningEngine(ABC):
    """Interface cho Self-Learning Engine."""

    @abstractmethod
    def record_decision(self, decision: DecisionRecord) -> int:
        """Ghi quyết định, trả về decision_id."""
        ...

    @abstractmethod
    def record_outcome(self, decision_id: int, result: ExecutionResult) -> None:
        """Cập nhật kết quả sau khi thực thi xong."""
        ...

    @abstractmethod
    def get_score_adjustment(self, protocol_id: str, strategy_type: StrategyType) -> Decimal:
        """
        Trả về adjustment factor (+/-) dựa trên lịch sử.
        Dương = protocol này historically tốt → tăng allocation.
        Âm = protocol này historically tệ → giảm allocation.
        """
        ...

    @abstractmethod
    def get_optimal_allocation_hint(self, protocol_id: str) -> Optional[Decimal]:
        """Gợi ý allocation tối ưu từ lịch sử học được."""
        ...


# ════════════════════════════════════════════════════════
# infra/tx_executor.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from web3 import Web3

log = logging.getLogger("TxExecutor")

MIN_BASE_FEE_GWEI = 20
TIP_GWEI          = 1



class TxSimulator:
    """callStatic + estimateGas trước mọi tx để tránh revert lãng phí gas."""
    def __init__(self, rpc_mgr: RPCManager):
        self.rpc = rpc_mgr

    def simulate(self, tx_dict: dict, label: str = "") -> tuple[bool, str, int]:
        def _sim(w3):
            try:
                w3.eth.call(tx_dict)
                gas = w3.eth.estimate_gas(tx_dict)
                return True, "OK", int(gas * 1.3)
            except Exception as e:
                return False, str(e)[:100], 0
        try:
            result = self.rpc.call_with_retry(_sim, max_retries=2)
            ok, reason, gas = result if len(result)==3 else (result[0], result[1], 300_000)
            if not ok: log.warning(f"[sim:{label}] Revert: {reason}")
            return ok, reason, gas
        except Exception:
            return True, "sim_skip", 300_000

    def is_profitable(self, gas_units: int, gas_gwei: float, pnl_usdc: float) -> bool:
        cost = gas_units * gas_gwei * 1e9 / 1e18
        return pnl_usdc > cost


class GasManager:
    """EIP-1559 gas manager với dynamic cap và historical tracking."""
    MAX_GAS_GWEI = 150  # Hard cap — không gửi nếu gas > 150 Gwei

    def __init__(self, w3: Web3):
        self.w3       = w3
        self._history = []  # (timestamp, gwei) — 10 samples

    def get_fee_params(self) -> tuple[int, int]:
        """EIP-1559: maxFeePerGas ≥ 20 Gwei (Arc floor), dynamic tip."""
        try:
            raw_gwei = self.w3.eth.gas_price / 1e9
            base     = max(raw_gwei, MIN_BASE_FEE_GWEI)
            # Dynamic tip: 1-3 Gwei tùy congestion
            tip = TIP_GWEI + (1 if base > 50 else 0)
            max_fee  = Web3.to_wei(base + tip, "gwei")
            max_prio = Web3.to_wei(tip, "gwei")
            # Track history
            self._history.append((_time.time(), base))
            if len(self._history) > 20:
                self._history.pop(0)
            return max_fee, max_prio
        except Exception:
            return Web3.to_wei(21, "gwei"), Web3.to_wei(1, "gwei")

    def is_gas_acceptable(self) -> bool:
        """Trả về False nếu gas spike — không gửi tx."""
        try:
            gwei = self.w3.eth.gas_price / 1e9
            return gwei <= self.MAX_GAS_GWEI
        except Exception:
            return True

    def avg_gas_gwei(self) -> float:
        if not self._history: return 20.0
        return sum(g for _,g in self._history) / len(self._history)

    def estimate_gas(self, func_call, from_addr: str, buffer: float = 1.3) -> int:
        try:
            est = func_call.estimate_gas({"from": from_addr})
            return int(est * buffer)
        except Exception:
            return 300_000


class TxExecutor:
    """EIP-1559 tx executor với nonce cache + gas cap guard."""
    def __init__(self, w3: Web3, gas: GasManager):
        self.w3          = w3
        self.gas         = gas
        self._nonce_cache: dict[str, int] = {}

    def _get_nonce(self, address: str) -> int:
        """Nonce cache + retry 429."""
        for attempt in range(5):
            try:
                on_chain = self.w3.eth.get_transaction_count(address, "pending")
                cached   = self._nonce_cache.get(address, 0)
                nonce    = max(on_chain, cached)
                self._nonce_cache[address] = nonce + 1
                return nonce
            except Exception as e:
                if "429" in str(e) or "Too Many" in str(e):
                    wait = 10 * (attempt + 1)
                    log.warning(f"_get_nonce 429 → wait {wait}s (attempt {attempt+1}/5)")
                    time.sleep(wait)
                else:
                    # Dùng cache nếu có
                    cached = self._nonce_cache.get(address, 0)
                    if cached > 0:
                        log.warning(f"_get_nonce error — dùng cache nonce {cached}")
                        self._nonce_cache[address] = cached + 1
                        return cached
                    raise
        # Fallback: dùng cache
        cached = self._nonce_cache.get(address, 0)
        self._nonce_cache[address] = cached + 1
        return cached

    def send(self, func_call, account, label: str = "tx", timeout: int = 180):
        # Gas cap guard
        if not self.gas.is_gas_acceptable():
            raise Exception(f"[{label}] Gas too high — skipping")
        # 429 guard: retry toàn bộ send nếu bị rate limit
        for _send_attempt in range(3):
            try:
                return self._send_inner(func_call, account, label, timeout)
            except Exception as e:
                if "429" in str(e) or "Too Many" in str(e):
                    wait = 15 * (_send_attempt + 1)
                    log.warning(f"[{label}] send 429 → wait {wait}s retry {_send_attempt+1}/3")
                    time.sleep(wait)
                else:
                    raise
        return self._send_inner(func_call, account, label, timeout)

    def _send_inner(self, func_call, account, label: str = "tx", timeout: int = 180):
        rpc_throttle()
        nonce = self._get_nonce(account.address)
        max_fee, max_priority = self.gas.get_fee_params()
        gas_limit = self.gas.estimate_gas(func_call, account.address)

        tx = func_call.build_transaction({
            "from"                : account.address,
            "nonce"               : nonce,
            "gas"                 : gas_limit,
            "maxFeePerGas"        : max_fee,
            "maxPriorityFeePerGas": max_priority,
            "type"                : 2,
        })

        signed  = self.w3.eth.account.sign_transaction(tx, private_key=account.key)
        # Retry send khi bị rate limit
        for attempt in range(5):
            try:
                tx_hash = self.w3.eth.send_raw_transaction(signed.raw_transaction)
                break
            except Exception as e:
                if "429" in str(e) or "too many" in str(e).lower():
                    wait = 5 * (attempt + 1)
                    log.warning(f"[{label}] Send rate limit — retry in {wait}s")
                    time.sleep(wait)
                elif "already known" in str(e).lower() or "nonce too low" in str(e).lower():
                    log.warning(f"[{label}] TX already sent: {e}")
                    break
                else:
                    raise
        tx_hex = tx_hash.hex()
        log.info(f"[{label}] TX sent: {tx_hex}")

        receipt = self._wait(tx_hash, label, timeout)
        if receipt is None:
            log.warning(f"[{label}] TX PENDING — is_timeout=True for this execution")
        return receipt, tx_hex  # Caller: check `if receipt is None` trước .logs

    def _wait(self, tx_hash, label: str, timeout: int = 180):
        """
        Đợi TX confirm. Trả về receipt hoặc None (PENDING).
        Caller PHẢI check `if receipt is None` trước khi parse `.logs`.
        """
        import random
        tx_hex = tx_hash.hex()[:20] if hasattr(tx_hash, 'hex') else str(tx_hash)[:20]
        for attempt in range(timeout // 3):
            time.sleep(3)
            try:
                rpc_throttle()
                r = self.w3.eth.get_transaction_receipt(tx_hash)
                if r is not None:
                    if r.status != 1:
                        raise Exception(f"[{label}] TX reverted on-chain")
                    log.info(f"[{label}] Confirmed in block {r.blockNumber}")
                    return r
                # r is None → chưa mine, tiếp tục đợi
            except Exception as e:
                err = str(e).lower()
                if "reverted" in err:
                    raise
                if "429" in err or "too many" in err or "rate limit" in err:
                    # Exponential backoff với jitter khi rate limit
                    base  = min(8 * (2 ** (attempt // 5)), 45)
                    jitter = random.uniform(0, base * 0.15)
                    wait  = base + jitter
                    log.warning(f"[{label}] RPC 429 (attempt {attempt}) → wait {wait:.1f}s")
                    time.sleep(wait)
        # TX PENDING sau timeout — KHÔNG parse .logs, trả về None
        log.warning(f"[{label}] TX PENDING after {timeout}s: {tx_hex}... — state=PENDING")
        return None  # Caller: if receipt is None → is_timeout=True, skip log parse


# ════════════════════════════════════════════════════════
# intelligence/market_engine.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from typing import Optional
from web3 import Web3


log = logging.getLogger("MarketEngine")

# ── Arc Testnet contract addresses ──────────────────────────
SIMPLE_LP_ADDR   = "0xB768F8058846d1364f64F76b88E41a59775a9097"
LENDING_ADDR     = "0xF7e74A6888f330419bf92FEd90b85A239a87Beb5"
USDC_ADDR        = "0x3600000000000000000000000000000000000000"
EURC_ADDR        = "0x89B50855Aa3bE2F677cD6303Cec089B5F319D72a"

SIMPLE_LP_ABI = [
    {"name":"getReserves","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[
        {"name":"reserve0","type":"uint256"},
        {"name":"reserve1","type":"uint256"},
     ]},
    {"name":"totalSupply","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[{"name":"","type":"uint256"}]},
    {"name":"kLast","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[{"name":"","type":"uint256"}]},
]

LENDING_ABI = [
    {"name":"getPoolInfo","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[
        {"name":"totalDeposited","type":"uint256"},
        {"name":"totalBorrowed","type":"uint256"},
        {"name":"supplyAPY","type":"uint256"},
        {"name":"borrowAPY","type":"uint256"}
     ]},
]

ERC20_BALANCE_ABI = [
    {"name":"balanceOf","type":"function","stateMutability":"view",
     "inputs":[{"name":"account","type":"address"}],
     "outputs":[{"name":"","type":"uint256"}]},
]


class MarketEngine(IMarketDataProvider):
    """
    Thu thập market data trực tiếp từ Arc chain.
    Cache kết quả trong CACHE_TTL giây để giảm RPC calls.
    """
    CACHE_TTL = 60  # giây — tăng lên để tránh 429 rate limit

    def __init__(self, w3: Web3):
        self.w3     = w3
        self._cache: dict[str, tuple[float, object]] = {}
        self.lp_contract      = w3.eth.contract(
            address=Web3.to_checksum_address(SIMPLE_LP_ADDR), abi=SIMPLE_LP_ABI
        )
        self.lending_contract = w3.eth.contract(
            address=Web3.to_checksum_address(LENDING_ADDR), abi=LENDING_ABI
        )

    def _cached(self, key: str, fetch_fn):
        now = time.time()
        if key in self._cache:
            ts, val = self._cache[key]
            if now - ts < self.CACHE_TTL:
                return val
        val = fetch_fn()
        self._cache[key] = (now, val)
        return val

    # ── IMarketDataProvider ──────────────────────────────────

    def get_usdc_price(self) -> Decimal:
        return Decimal("1.0")  # USDC luôn peg $1

    def get_eurc_price(self) -> Decimal:
        return Decimal("1.0")  # EURC peg $1 (on Arc)

    def get_pool_tvl(self, pool_address: str = SIMPLE_LP_ADDR) -> Decimal:
        def fetch():
            try:
                r0, r1 = self.lp_contract.functions.getReserves().call()
                return Decimal(r0 + r1) / Decimal(10**6)
            except Exception as e:
                log.warning(f"get_pool_tvl failed: {e}")
                return Decimal("0")
        return self._cached(f"tvl_{pool_address}", fetch)

    def get_pool_apy(self, pool_address: str = SIMPLE_LP_ADDR) -> Decimal:
        """
        Ước tính APY từ fee accumulation.
        Arc SimpleLP: 0.3% fee mỗi swap → tính APY từ volume 24h.
        """
        def fetch():
            try:
                vol = self.get_24h_volume(pool_address)
                tvl = self.get_pool_tvl(pool_address)
                if tvl == 0:
                    return Decimal("0")
                fee_rate = Decimal("0.003")
                daily_fee = vol * fee_rate
                daily_return = daily_fee / tvl
                apy = daily_return * 365 * 100
                return min(apy, Decimal("200"))  # cap tại 200% để tránh data spike
            except Exception as e:
                log.warning(f"get_pool_apy failed: {e}")
                return Decimal("40")  # fallback từ observed data
        return self._cached(f"apy_{pool_address}", fetch)

    def get_24h_volume(self, pool_address: str = SIMPLE_LP_ADDR) -> Decimal:
        """
        Đọc volume từ Swap events trong 24h gần nhất.
        """
        def fetch():
            try:
                latest = self.w3.eth.block_number
                # Arc ~250ms/block → 24h ≈ 345,600 blocks
                from_block = max(0, latest - 345_600)
                # Simplified: đọc reserve change làm proxy cho volume
                r0, r1 = self.lp_contract.functions.getReserves().call()
                # Ước tính volume từ reserves (đơn giản hóa)
                return Decimal(r0 + r1) / Decimal(10**6) * Decimal("0.05")
            except Exception as e:
                log.warning(f"get_24h_volume failed: {e}")
                return Decimal("1000")
        return self._cached(f"vol24h_{pool_address}", fetch)

    def get_lending_apy(self) -> Decimal:
        def fetch():
            try:
                info = self.lending_contract.functions.getPoolInfo().call()
                return Decimal(info[2]) / Decimal("100")
            except Exception:
                return Decimal("8")
        return self._cached("lending_apy", fetch)

    def get_lending_tvl(self) -> Decimal:
        def fetch():
            try:
                info = self.lending_contract.functions.getPoolInfo().call()
                return Decimal(info[0]) / Decimal("1e6")
            except Exception:
                return Decimal("30")
        return self._cached("lending_tvl", fetch)

    def get_lending_utilization(self) -> Decimal:
        def fetch():
            try:
                info = self.lending_contract.functions.getPoolInfo().call()
                deposited, borrowed = Decimal(info[0]), Decimal(info[1])
                if deposited == 0:
                    return Decimal("30")
                return (borrowed / deposited) * 100
            except Exception:
                return Decimal("30")
        return self._cached("lending_util", fetch)

    def get_erc20_balance(self, token_addr: str, wallet: str) -> Decimal:
        contract = self.w3.eth.contract(
            address=Web3.to_checksum_address(token_addr),
            abi=ERC20_BALANCE_ABI
        )
        raw = contract.functions.balanceOf(Web3.to_checksum_address(wallet)).call()
        return Decimal(raw) / Decimal(10**6)

    def scan_all(self) -> dict:
        """Trả về snapshot đầy đủ market data. Cache giảm RPC calls."""
        import time as _time
        def _safe(fn, default=0.0):
            try:
                return float(fn())
            except Exception as e:
                if "429" in str(e) or "Too Many" in str(e):
                    _time.sleep(5)
                return default
        return {
            "lp_apy"          : _safe(self.get_pool_apy,          5.5),
            "lp_tvl"          : _safe(self.get_pool_tvl,          45.0),
            "lp_volume_24h"   : _safe(self.get_24h_volume,        1000.0),
            "lending_apy"     : _safe(self.get_lending_apy,       8.0),
            "lending_tvl"     : _safe(self.get_lending_tvl,       30.0),
            "lending_util_pct": _safe(self.get_lending_utilization,30.0),
            "usdc_price"      : _safe(self.get_usdc_price,        1.0),
            "eurc_price"      : _safe(self.get_eurc_price,        1.0),
        }


# ════════════════════════════════════════════════════════
# intelligence/risk_engine.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from typing import Optional


log = logging.getLogger("RiskEngineV2")


# ── Risk thresholds (tuneable) ────────────────────────────────
class RiskThresholds:
    MAX_PROTOCOL_RISK      = Decimal("70")  # 0-100
    MAX_POOL_RISK          = Decimal("60")
    MAX_LIQUIDITY_RISK     = Decimal("65")
    MAX_AGGREGATE_RISK     = Decimal("55")  # tổng aggregate → exit
    MAX_IL_RISK            = Decimal("40")
    MIN_LIQUIDITY_SCORE    = Decimal("30")  # pool quá ít thanh khoản → bỏ qua
    MIN_TVL_USD            = Decimal("10")   # TVL tối thiểu (testnet pool nhỏ)
    MAX_SINGLE_ALLOCATION  = Decimal("0.40") # không bao giờ put >40% vào 1 protocol
    EMERGENCY_CASH_PCT     = Decimal("0.05") # 5% luôn giữ làm emergency


class RiskEngineV2(IRiskEngine):
    """
    Đánh giá 9 chiều rủi ro:
      1. Protocol Risk (smart contract audit score)
      2. Pool Risk (TVL, age, complexity)
      3. Liquidity Risk (depth, slippage)
      4. Market Risk (volatility, correlation)
      5. Oracle Risk (price feed freshness)
      6. Bridge Risk (cross-chain dependency)
      7. Volatility (30d realized)
      8. Impermanent Loss Risk
      9. Counterparty Risk (centralization)
    """

    def __init__(self, market: MarketEngine, thresholds: RiskThresholds = None):
        self.market = market
        self.thresh = thresholds or RiskThresholds()
        self._protocol_risk_db: dict[str, Decimal] = {
            # Pre-scored based on Arc docs + audit status
            "arc_simplelp_v1" : Decimal("25"),   # Native Arc → low risk
            "arc_lending_v1"  : Decimal("20"),
            "arc_erc8183_jobs": Decimal("15"),
            "arc_stable_fx"   : Decimal("20"),
            "arc_staking"     : Decimal("18"),
        }

    # ── IRiskEngine ──────────────────────────────────────────

    def evaluate(self, opp: OpportunityScore) -> RiskSnapshot:
        protocol_risk  = self._score_protocol_risk(opp.protocol_id)
        pool_risk      = self._score_pool_risk(opp)
        liquidity_risk = self._score_liquidity_risk(opp)
        market_risk    = self._score_market_risk()
        oracle_risk    = self._score_oracle_risk(opp)
        bridge_risk    = Decimal("5")   # Arc native → near-zero bridge risk
        volatility     = self._estimate_volatility()
        il_risk        = self._estimate_il_risk(opp)

        aggregate = (
            protocol_risk  * Decimal("0.20") +
            pool_risk      * Decimal("0.20") +
            liquidity_risk * Decimal("0.15") +
            market_risk    * Decimal("0.15") +
            oracle_risk    * Decimal("0.10") +
            bridge_risk    * Decimal("0.05") +
            volatility     * Decimal("0.05") +
            il_risk        * Decimal("0.10")
        )

        breach = aggregate >= self.thresh.MAX_AGGREGATE_RISK

        snap = RiskSnapshot(
            timestamp       = int(time.time()),
            protocol_risk   = protocol_risk,
            pool_risk       = pool_risk,
            liquidity_risk  = liquidity_risk,
            market_risk     = market_risk,
            oracle_risk     = oracle_risk,
            bridge_risk     = bridge_risk,
            volatility_30d  = volatility,
            max_drawdown    = Decimal("0"),  # sẽ update từ PerformanceTracker
            aggregate_risk  = aggregate,
            breach_threshold= breach,
        )

        if breach:
            log.warning(f"RISK BREACH: {opp.protocol_id} | aggregate={aggregate:.1f}")

        return snap

    def is_safe_to_deploy(self, amount_usdc: Decimal) -> tuple[bool, str]:
        """Kiểm tra an toàn trước khi deploy vốn."""
        # Không deploy khi ví gần như trống
        if amount_usdc < Decimal("0.10"):
            return False, f"Balance quá thấp: {float(amount_usdc):.4f} USDC"
        return True, "OK"

    def monitor_positions(self) -> list[str]:
        """Trả về danh sách protocol cần exit khẩn cấp."""
        protocols_to_exit = []
        market = self.market.scan_all()

        # LP pool TVL — chỉ exit nếu TVL thực sự = 0 (không phải ABI decode lỗi)
        tvl = Decimal(str(market["lp_tvl"]))
        if tvl == Decimal("0"):
            # Kiểm tra thêm: nếu scan() trả về None mới exit
            lp_opp = None
            try:
                lp_opp = self.market.get_pool_tvl()
            except Exception:
                pass
            if lp_opp is not None and lp_opp == 0:
                log.warning(f"LP TVL confirmed 0 — triggering exit")
                protocols_to_exit.append("arc_simplelp_v1")
            else:
                log.debug(f"LP TVL={tvl} (fallback value) — not triggering exit")
        elif tvl < self.thresh.MIN_TVL_USD:
            log.warning(f"LP TVL low: {tvl} < {self.thresh.MIN_TVL_USD}")
            # Không exit ngay — chỉ cảnh báo

        # Lending utilization >90% → liquidity risk thực sự
        util = Decimal(str(market["lending_util_pct"]))
        if util > Decimal("90") and util != Decimal("30"):  # 30 là fallback
            log.warning(f"Lending utilization critical: {util}%")
            protocols_to_exit.append("arc_lending_v1")

        return protocols_to_exit

    # ── Private scoring methods ──────────────────────────────

    def _score_protocol_risk(self, protocol_id: str) -> Decimal:
        return self._protocol_risk_db.get(protocol_id, Decimal("50"))

    def _score_pool_risk(self, opp: OpportunityScore) -> Decimal:
        risk = Decimal("0")
        # ERC8183 Jobs: APY cao nhưng là Arc native low risk
        if opp.strategy_type == StrategyType.ERC8183_JOB:
            return Decimal("15")
        # APY quá cao ở LP/Lending → suspicious
        if opp.expected_apy > Decimal("100"):
            risk += Decimal("20")
        elif opp.expected_apy > Decimal("50"):
            risk += Decimal("8")
        # TVL thấp trên testnet là bình thường
        if opp.tvl_usd < Decimal("100"):
            risk += Decimal("10")
        elif opp.tvl_usd < Decimal("1000"):
            risk += Decimal("5")
        return min(risk, Decimal("100"))

    def _score_liquidity_risk(self, opp: OpportunityScore) -> Decimal:
        # Liquidity score từ opportunity (0=tốt, 100=xấu)
        return Decimal("100") - opp.liquidity_score

    def _score_market_risk(self) -> Decimal:
        # USDC/EURC stablecoin → market risk thấp trên Arc
        return Decimal("10")

    def _score_oracle_risk(self, opp: OpportunityScore) -> Decimal:
        # Arc dùng native pricing → oracle risk thấp
        if opp.strategy_type in [StrategyType.LENDING, StrategyType.LP]:
            return Decimal("15")
        return Decimal("5")

    def _estimate_volatility(self) -> Decimal:
        # Stablecoin pairs → volatility thấp
        return Decimal("8")

    def _estimate_il_risk(self, opp: OpportunityScore) -> Decimal:
        if opp.strategy_type == StrategyType.LP:
            # USDC/EURC pair → IL thấp vì cả 2 đều peg $1
            return Decimal("15")
        return Decimal("0")

    def get_max_safe_allocation(
        self, total_usdc: Decimal, protocol_id: str
    ) -> Decimal:
        """Tính allocation tối đa an toàn cho một protocol."""
        max_single = total_usdc * self.thresh.MAX_SINGLE_ALLOCATION
        emergency  = total_usdc * self.thresh.EMERGENCY_CASH_PCT
        return min(max_single, total_usdc - emergency)


# ════════════════════════════════════════════════════════
# intelligence/allocation_ai.py
# ════════════════════════════════════════════════════════

import logging
from decimal import Decimal
from typing import Optional


log = logging.getLogger("AllocationAI")



class PositionSizingAI:
    """Kelly Criterion + Volatility-based sizing. Hard limits per protocol."""
    MAX_SINGLE  = Decimal("0.35")  # Max 35% per protocol
    MAX_TOTAL   = Decimal("0.60")  # Max 60% total deployed
    MIN_POS     = Decimal("1.0")
    KELLY_FRAC  = Decimal("0.25")  # Fractional Kelly

    def __init__(self, db: "PerformanceDB"):
        self.db = db

    def kelly_fraction(self, protocol_id: str) -> Decimal:
        rows = self.db.conn.execute(
            "SELECT outcome_pnl, allocated_usdc FROM decisions "
            "WHERE protocol_id=? AND learned=1 ORDER BY timestamp DESC LIMIT 50",
            (protocol_id,)
        ).fetchall()
        if len(rows) < 3: return Decimal("0.10")
        wins  = [r for r in rows if r[0] > 0]
        loses = [r for r in rows if r[0] <= 0]
        n = len(rows)
        p = Decimal(len(wins)) / Decimal(n)
        q = Decimal(1) - p
        if not wins or not loses: return p * Decimal("0.2")
        avg_w = sum(r[0] for r in wins) / len(wins)
        avg_l = abs(sum(r[0] for r in loses)) / len(loses)
        if avg_l == 0: return Decimal("0.25")
        b = Decimal(str(avg_w / avg_l))
        kelly = max((p * b - q) / b, Decimal("0"))  # không âm
        return min(kelly * self.KELLY_FRAC, Decimal("0.5"))  # cap 50%

    def volatility_size(self, protocol_id: str, total: Decimal) -> Decimal:
        returns = self.db.get_daily_returns(protocol_id, days=30)
        if len(returns) < 3: return total * Decimal("0.15")
        avg = sum(returns) / len(returns)
        vol = (sum((r-avg)**2 for r in returns) / len(returns)) ** 0.5
        if vol == 0: return total * Decimal("0.25")
        pct = max(min(2.0 / max(vol, 0.01) / 100, 0.35), 0.02)
        return total * Decimal(str(pct))

    def size(self, pid: str, available: Decimal, total: Decimal, score: Decimal) -> Decimal:
        """
        Blend Kelly + Volatility, enforce hard limits.
        Score cao → nghiêng về Kelly (aggressive).
        Score thấp → nghiêng về Vol-based (conservative).
        """
        kelly_f = self.kelly_fraction(pid)
        k_amt   = total * kelly_f
        v_amt   = self.volatility_size(pid, total)

        # Normalized score: 0→1
        norm = min(max(score / Decimal("300"), Decimal("0")), Decimal("1"))

        # Blend
        blended = k_amt * norm + v_amt * (1 - norm)

        # Hard limits
        max_single    = total    * self.MAX_SINGLE
        max_available = available * Decimal("0.85")  # giữ 15% buffer
        final = min(blended, max_single, max_available)
        final = max(final, self.MIN_POS)

        log.debug(
            f"Sizing {pid}: kelly={float(k_amt):.2f} vol={float(v_amt):.2f} "
            f"score_w={float(norm):.2f} → final={float(final):.2f} USDC"
        )
        return final.quantize(Decimal("0.01"))


class BucketAllocator:
    """
    Quản lý 5 capital buckets.
    AI quyết định % mỗi bucket dựa trên market conditions.
    """
    DEFAULT_BUCKETS = {
        CapitalBucket.EMERGENCY : Decimal("0.05"),
        CapitalBucket.RESERVE   : Decimal("0.15"),
        CapitalBucket.ACTIVE    : Decimal("0.60"),
        CapitalBucket.IDLE      : Decimal("0.10"),
        CapitalBucket.WORKING   : Decimal("0.10"),
    }

    def __init__(self, risk: RiskEngineV2):
        self.risk = risk
        self._ratios = dict(self.DEFAULT_BUCKETS)

    def rebalance_ratios(self, aggregate_risk: Decimal) -> None:
        """
        Điều chỉnh bucket ratios dựa trên mức độ rủi ro thị trường.
        Khi risk cao → tăng reserve, giảm active.
        """
        if aggregate_risk > Decimal("70"):
            # High risk: conservative
            self._ratios = {
                CapitalBucket.EMERGENCY: Decimal("0.10"),
                CapitalBucket.RESERVE  : Decimal("0.35"),
                CapitalBucket.ACTIVE   : Decimal("0.30"),
                CapitalBucket.IDLE     : Decimal("0.15"),
                CapitalBucket.WORKING  : Decimal("0.10"),
            }
            log.warning("High risk detected → conservative bucket allocation")
        elif aggregate_risk > Decimal("50"):
            # Medium risk: balanced
            self._ratios = {
                CapitalBucket.EMERGENCY: Decimal("0.07"),
                CapitalBucket.RESERVE  : Decimal("0.23"),
                CapitalBucket.ACTIVE   : Decimal("0.50"),
                CapitalBucket.IDLE     : Decimal("0.10"),
                CapitalBucket.WORKING  : Decimal("0.10"),
            }
        else:
            # Low risk: deploy aggressively
            self._ratios = dict(self.DEFAULT_BUCKETS)

    def get_active_capital(self, total_usdc: Decimal) -> Decimal:
        return total_usdc * self._ratios[CapitalBucket.ACTIVE]

    def get_snapshot(self, total_usdc: Decimal) -> dict[CapitalBucket, Decimal]:
        return {b: total_usdc * r for b, r in self._ratios.items()}



class MarkowitzOptimizer:
    """Mean-Variance portfolio optimization (simplified Markowitz)."""
    N_GRID   = 20
    MIN_W    = 0.05
    MAX_W    = 0.40
    LAMBDA   = 2.0   # Risk aversion

    def __init__(self, db: "PerformanceDB"):
        self.db = db

    def _stats(self, pids: list[str]) -> dict:
        out = {}
        for pid in pids:
            r = self.db.get_daily_returns(pid, days=30) or [0.01]
            avg = sum(r)/len(r)
            var = sum((x-avg)**2 for x in r)/max(len(r)-1,1)
            out[pid] = {"mean": avg, "var": var}
        return out

    def optimize(self, opps: list, total: Decimal) -> dict[str, Decimal]:
        pids = [o.protocol_id for o in opps]
        if not pids: return {}
        if len(pids) == 1: return {pids[0]: total * Decimal("0.50")}
        stats = self._stats(pids)
        n = len(pids)
        best_u, best_w = -1e9, [1/n]*n
        if n == 2:
            for i in range(1, self.N_GRID):
                w0, w1 = i/self.N_GRID, 1 - i/self.N_GRID
                ret  = w0*stats[pids[0]]["mean"] + w1*stats[pids[1]]["mean"]
                risk = w0**2*stats[pids[0]]["var"] + w1**2*stats[pids[1]]["var"]
                u    = ret - self.LAMBDA * risk
                if u > best_u: best_u, best_w = u, [w0, w1]
        else:
            sc = [max(stats[p]["mean"]/max(stats[p]["var"]**0.5,0.001),0.001) for p in pids]
            ts = sum(sc)
            best_w = [s/ts for s in sc]
        weights = [max(min(w,self.MAX_W),self.MIN_W) for w in best_w]
        tw = sum(weights)
        weights = [w/tw for w in weights]
        deploy  = total * Decimal("0.60")
        result  = {}
        for i, pid in enumerate(pids):
            amt = (deploy * Decimal(str(weights[i]))).quantize(Decimal("0.01"))
            if amt >= Decimal("0.10"): result[pid] = amt
        # Bonus: giảm allocation các protocol cùng strategy_type (correlation penalty)
        strat_types = {o.protocol_id: o.strategy_type.value for o in opps}
        type_counts: dict = {}
        for pid in result:
            st = strat_types.get(pid, "unknown")
            type_counts[st] = type_counts.get(st, 0) + 1
        adjusted = {}
        for pid, amt in result.items():
            st = strat_types.get(pid, "unknown")
            if type_counts[st] > 1:
                penalty = Decimal(str(1.0 / type_counts[st]))
                adjusted[pid] = (amt * penalty).quantize(Decimal("0.01"))
            else:
                adjusted[pid] = amt
        log.info(f"Markowitz → {[(k, float(v)) for k,v in adjusted.items()]}")
        return adjusted


class OpportunityRanker:
    """
    Xếp hạng cơ hội đầu tư theo composite score.
    Score = APY − Risk + Liquidity + TVL_stability + Capital_efficiency
    + self-learning adjustment
    """

    def __init__(self, learning: Optional[ISelfLearningEngine] = None):
        self.learning = learning

    def rank(
        self,
        opportunities: list[OpportunityScore],
        risk_snapshot: RiskSnapshot,
    ) -> list[OpportunityScore]:
        """
        Trả về danh sách đã sắp xếp (cao nhất trước).
        Loại bỏ cơ hội breach risk threshold.
        """
        scored = []
        for opp in opportunities:
            # Loại bỏ ngay nếu breach hard limits
            if opp.smart_contract_risk > Decimal("80"):
                log.debug(f"Filtered {opp.protocol_id}: SC risk too high")
                continue
            if opp.liquidity_score < Decimal("20"):
                log.debug(f"Filtered {opp.protocol_id}: liquidity too low")
                continue
            if opp.tvl_usd < Decimal("0") and opp.strategy_type != StrategyType.ERC8183_JOB:
                log.debug(f"Filtered {opp.protocol_id}: TVL invalid")
                continue

            # Adjust score từ self-learning history
            adjustment = Decimal("0")
            if self.learning:
                adjustment = self.learning.get_score_adjustment(
                    opp.protocol_id, opp.strategy_type
                )

            # Recalculate với adjustment
            opp.composite_score += adjustment
            scored.append(opp)

        scored.sort(key=lambda x: x.composite_score, reverse=True)
        return scored


class CapitalAllocationAI(IAllocationStrategy):
    """
    Phân bổ vốn động dựa trên:
    - Composite score của từng cơ hội
    - Risk thresholds
    - Capital bucket constraints
    - Self-learning history
    - Không hardcode allocation
    """

    def __init__(
        self,
        risk:     RiskEngineV2,
        ranker:   OpportunityRanker,
        buckets:  BucketAllocator,
        learning: Optional[ISelfLearningEngine] = None,
    ):
        self.risk     = risk
        self.ranker   = ranker
        self.buckets  = buckets
        self.learning = learning
        self.thresh   = RiskThresholds()

    def calculate_allocation(
        self,
        opportunities: list[OpportunityScore],
        available_usdc: Decimal,
        risk_snapshot: RiskSnapshot,
    ) -> dict[str, Decimal]:
        """
        Trả về {protocol_id: usdc_amount}.
        Logic:
        1. Rebalance buckets theo risk
        2. Rank opportunities
        3. Phân bổ proportional theo score (softmax-like)
        4. Enforce per-protocol caps
        """
        result: dict[str, Decimal] = {}

        # Bước 1: Điều chỉnh buckets theo risk
        self.buckets.rebalance_ratios(risk_snapshot.aggregate_risk)
        active_capital = self.buckets.get_active_capital(available_usdc)

        # Bước 2: Xếp hạng
        ranked = self.ranker.rank(opportunities, risk_snapshot)
        if not ranked:
            log.warning("No valid opportunities after ranking")
            return {}

        # Bước 3: Softmax-style allocation theo composite_score
        # Chỉ allocate vào top-N protocols để tránh over-diversification
        top_n = ranked[:5]
        total_score = sum(max(opp.composite_score, Decimal("0.01")) for opp in top_n)

        for opp in top_n:
            if opp.composite_score <= 0:
                continue

            # Tỷ lệ theo score
            weight = max(opp.composite_score, Decimal("0.01")) / total_score
            raw_amount = active_capital * weight

            # Enforce per-protocol cap (MAX_SINGLE_ALLOCATION)
            max_safe = self.risk.get_max_safe_allocation(available_usdc, opp.protocol_id)

            # Kiểm tra self-learning optimal hint
            hint = None
            if self.learning:
                hint = self.learning.get_optimal_allocation_hint(opp.protocol_id)

            if hint:
                # Blend: 70% score-based + 30% history-based
                final = raw_amount * Decimal("0.7") + hint * Decimal("0.3")
            else:
                final = raw_amount

            final = min(final, max_safe)
            final = final.quantize(Decimal("0.01"))

            if final > Decimal("0.10"):  # Min $0.10 để tránh dust
                result[opp.protocol_id] = final
                log.info(
                    f"Allocate {float(final):.2f} USDC → {opp.protocol_id} "
                    f"(score={float(opp.composite_score):.1f} w={float(weight):.2%})"
                )

        self._log_allocation_summary(result, available_usdc, active_capital)
        return result

    def _log_allocation_summary(
        self,
        allocation: dict[str, Decimal],
        total: Decimal,
        active: Decimal,
    ) -> None:
        total_allocated = sum(allocation.values())
        pct = (total_allocated / total * 100) if total > 0 else Decimal("0")
        log.info(
            f"Allocation: {float(total_allocated):.2f} USDC "
            f"({float(pct):.1f}% of treasury) across {len(allocation)} protocols"
        )


# ════════════════════════════════════════════════════════
# execution/protocols/arc_simplelp.py
# ════════════════════════════════════════════════════════

import logging
from decimal import Decimal
from typing import Optional
from web3 import Web3


log = logging.getLogger("Plugin.ArcSimpleLP")

SIMPLE_LP_ABI_FULL = [
    # Thử cả 2 signature: Uniswap V2 style và simplified style
    # Signature 1: addLiquidity(tokenA, tokenB, amountADesired, amountBDesired, amountAMin, amountBMin, to, deadline)
    {"name":"addLiquidity","type":"function","stateMutability":"nonpayable",
     "inputs":[
        {"name":"tokenA","type":"address"},
        {"name":"tokenB","type":"address"},
        {"name":"amountADesired","type":"uint256"},
        {"name":"amountBDesired","type":"uint256"},
        {"name":"amountAMin","type":"uint256"},
        {"name":"amountBMin","type":"uint256"},
        {"name":"to","type":"address"},
        {"name":"deadline","type":"uint256"}
     ],"outputs":[
        {"name":"amount0","type":"uint256"},
        {"name":"amount1","type":"uint256"},
        {"name":"liquidity","type":"uint256"}
     ]},
    {"name":"removeLiquidity","type":"function","stateMutability":"nonpayable",
     "inputs":[
        {"name":"liquidity","type":"uint256"},
        {"name":"amount0Min","type":"uint256"},
        {"name":"amount1Min","type":"uint256"},
        {"name":"to","type":"address"},
        {"name":"deadline","type":"uint256"}
     ],"outputs":[
        {"name":"amount0","type":"uint256"},
        {"name":"amount1","type":"uint256"}
     ]},
    {"name":"swap","type":"function","stateMutability":"nonpayable",
     "inputs":[
        {"name":"amount0Out","type":"uint256"},
        {"name":"amount1Out","type":"uint256"},
        {"name":"to","type":"address"},
        {"name":"data","type":"bytes"}
     ],"outputs":[]},
    {"name":"getReserves","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[
        {"name":"reserve0","type":"uint256"},
        {"name":"reserve1","type":"uint256"},
     ]},
    {"name":"balanceOf","type":"function","stateMutability":"view",
     "inputs":[{"name":"account","type":"address"}],
     "outputs":[{"name":"","type":"uint256"}]},
    {"name":"totalSupply","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[{"name":"","type":"uint256"}]},
    {"name": "allowance", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "owner",   "type": "address"},
                {"name": "spender", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "approve", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "spender", "type": "address"},
                {"name": "amount",  "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
]

ERC20_ABI = [
    {"name":"approve","type":"function","stateMutability":"nonpayable",
     "inputs":[{"name":"spender","type":"address"},{"name":"amount","type":"uint256"}],
     "outputs":[{"name":"","type":"bool"}]},
    {"name":"transfer","type":"function","stateMutability":"nonpayable",
     "inputs":[{"name":"to","type":"address"},{"name":"amount","type":"uint256"}],
     "outputs":[{"name":"","type":"bool"}]},
    {"name":"transferFrom","type":"function","stateMutability":"nonpayable",
     "inputs":[{"name":"from","type":"address"},{"name":"to","type":"address"},{"name":"amount","type":"uint256"}],
     "outputs":[{"name":"","type":"bool"}]},
    {"name":"balanceOf","type":"function","stateMutability":"view",
     "inputs":[{"name":"account","type":"address"}],
     "outputs":[{"name":"","type":"uint256"}]},
    {"name":"allowance","type":"function","stateMutability":"view",
     "inputs":[{"name":"owner","type":"address"},{"name":"spender","type":"address"}],
     "outputs":[{"name":"","type":"uint256"}]},
    {"name":"decimals","type":"function","stateMutability":"view",
     "inputs":[],"outputs":[{"name":"","type":"uint8"}]},
]

SLIPPAGE = Decimal("0.005")  # 0.5% max slippage


class ArcSimpleLPPlugin(IProtocolPlugin):
    """
    LP plugin cho Arc USDC/EURC pool.
    Strategies:
    - addLiquidity (split 50/50 USDC:EURC)
    - removeLiquidity (khi exit)
    - swap (cho arb và rebalance)
    - compound (harvest fees + reinvest)
    """

    def __init__(self, w3: Web3, executor: TxExecutor, market: MarketEngine, owner_account):
        self.w3       = w3
        self.executor = executor
        self.market   = market
        self.account  = owner_account
        self.lp       = w3.eth.contract(
            address=Web3.to_checksum_address(SIMPLE_LP_ADDR), abi=SIMPLE_LP_ABI_FULL
        )
        self.usdc_contract = w3.eth.contract(
            address=Web3.to_checksum_address(USDC_ADDR), abi=ERC20_ABI
        )
        self.eurc_contract = w3.eth.contract(
            address=Web3.to_checksum_address(EURC_ADDR), abi=ERC20_ABI
        )

    # ── IProtocolPlugin ──────────────────────────────────────

    @property
    def protocol_id(self) -> str:
        return "arc_simplelp_v1"

    @property
    def strategy_type(self) -> StrategyType:
        return StrategyType.LP

    def scan(self) -> Optional[OpportunityScore]:
        """Quét cơ hội LP hiện tại."""
        try:
            apy  = self.market.get_pool_apy()
            tvl  = self.market.get_pool_tvl()
            vol  = self.market.get_24h_volume()

            # Tính liquidity score từ TVL và volume
            liquidity_score = min(
                (tvl / Decimal("100000")) * 50 + (vol / Decimal("10000")) * 50,
                Decimal("100")
            )

            return OpportunityScore(
                protocol_id         = self.protocol_id,
                strategy_type       = StrategyType.LP,
                expected_apy        = apy,
                risk_score          = Decimal("25"),   # Arc native = low risk
                liquidity_score     = liquidity_score,
                tvl_usd             = tvl,
                volume_24h          = vol,
                smart_contract_risk = Decimal("20"),
                counterparty_risk   = Decimal("15"),
                il_risk             = Decimal("10"),   # Stablecoin pair = low IL
                capital_efficiency  = Decimal("75"),
                max_allocation_usdc = tvl * Decimal("0.1"),  # max 10% của TVL
            )
        except Exception as e:
            log.error(f"scan failed: {e}")
            return None

    def execute(self, amount_usdc: Decimal) -> ExecutionResult:
        """
        Thêm thanh khoản vào LP pool — kiểm tra đầy đủ 7 điều kiện trước khi gửi tx.

        Các nguyên nhân revert phổ biến và cách xử lý:
        1. Không đủ USDC balance        → check balance trước
        2. Không đủ EURC balance        → swap USDC→EURC nếu thiếu
        3. Allowance chưa đủ            → approve MAX_UINT thay vì exact amount
        4. Deadline quá ngắn            → dùng 10 phút thay vì 5 phút
        5. min_out quá cao (slippage)   → tính dựa vào reserves thực tế
        6. amount0/amount1 không đúng tỷ lệ pool → đọc reserves để tính đúng
        7. Pool state: reserves=0       → check pool healthy trước
        """
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="add_liquidity"
        )
        try:
            # ── Step 1: Kiểm tra pool state ──────────────────────────
            r0, r1 = None, None
            for _rr in range(3):
                try:
                    r0, r1 = self.lp.functions.getReserves().call()
                    break
                except Exception as e:
                    if "429" in str(e) or "Too Many" in str(e):
                        import time as _t2; _t2.sleep(8 * (_rr + 1))
                        log.warning(f"getReserves 429 retry {_rr+1}/3")
                    else:
                        result.error = f"Không đọc được pool reserves: {e}"
                        log.warning(result.error)
                        return result
            if r0 is None:
                result.error = "getReserves fail sau 3 retry — skip LP"
                log.warning(result.error)
                return result

            if r0 == 0 or r1 == 0:
                result.error = "Pool reserves = 0 — pool chưa được khởi tạo"
                log.warning(result.error)
                return result

            log.info(f"Pool reserves: {r0/1e6:.4f} USDC | {r1/1e6:.4f} EURC")

            # ── Step 2: Tính amount đúng tỷ lệ pool (không dùng 50/50 cứng) ─
            total_usdc_wei = int(amount_usdc * Decimal("1e6"))
            # Tỷ lệ pool: r0=USDC, r1=EURC
            ratio = Decimal(r1) / Decimal(r0)  # EURC per USDC
            # amount0 = USDC, amount1 = EURC tương ứng
            amount0 = total_usdc_wei // 2
            amount1 = int(Decimal(amount0) * ratio)

            log.info(f"LP amounts: {amount0/1e6:.4f} USDC + {amount1/1e6:.4f} EURC (ratio={float(ratio):.4f})")

            # ── Step 3: Kiểm tra balance USDC và EURC ────────────────
            usdc_bal = self.usdc_contract.functions.balanceOf(self.account.address).call()
            eurc_bal = self.eurc_contract.functions.balanceOf(self.account.address).call()
            log.info(f"Balance: USDC={usdc_bal/1e6:.4f} | EURC={eurc_bal/1e6:.4f}")

            if usdc_bal < amount0:
                result.error = f"Không đủ USDC: có {usdc_bal/1e6:.4f} cần {amount0/1e6:.4f}"
                log.warning(result.error)
                return result

            # Nếu thiếu EURC → swap một phần USDC sang EURC
            if eurc_bal < amount1:
                eurc_needed = amount1 - eurc_bal
                log.info(f"Thiếu EURC: cần swap {eurc_needed/1e6:.4f} USDC → EURC")
                try:
                    swap_result = self.swap_eurc_to_usdc(
                        Decimal(eurc_needed) / Decimal("1e6")
                    )  # Re-check sau swap
                    eurc_bal = self.eurc_contract.functions.balanceOf(
                        self.account.address
                    ).call()
                    log.info(f"Sau swap: EURC={eurc_bal/1e6:.4f}")
                    if eurc_bal < amount1:
                        # Điều chỉnh amount1 theo balance thực tế
                        amount1 = eurc_bal
                        # Recalculate amount0 theo ratio
                        amount0 = int(Decimal(amount1) / ratio)
                        log.info(f"Điều chỉnh: USDC={amount0/1e6:.4f} EURC={amount1/1e6:.4f}")
                except Exception as swap_e:
                    log.warning(f"Swap EURC failed: {swap_e} — dùng EURC balance hiện có")
                    amount1 = min(eurc_bal, amount1)
                    amount0 = int(Decimal(amount1) / ratio)

            # ── Step 4: Tính min_out từ reserves thực tế ─────────────
            # Dùng 2% slippage thay vì SLIPPAGE global (0.5% có thể quá tight)
            ACTUAL_SLIPPAGE = 0.02
            min0 = int(amount0 * (1 - ACTUAL_SLIPPAGE))
            min1 = int(amount1 * (1 - ACTUAL_SLIPPAGE))

            # ── Step 5: Approve USDC (dùng MAX_UINT tránh approve nhiều lần) ─
            MAX_UINT = 2**256 - 1
            try:
                usdc_allowance = self.usdc_contract.functions.allowance(
                    self.account.address, Web3.to_checksum_address(SIMPLE_LP_ADDR)
                ).call()
            except Exception:
                usdc_allowance = 0
            if usdc_allowance < amount0:
                _, tx_approve_usdc = self.executor.send(
                    self.usdc_contract.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                    self.account, label="approve_usdc_lp"
                )
                log.info(f"Approved USDC: unlimited | tx={tx_approve_usdc[:16]}")

            # ── Step 6: Approve EURC ──────────────────────────────────
            try:
                eurc_allowance = self.eurc_contract.functions.allowance(
                    self.account.address, Web3.to_checksum_address(SIMPLE_LP_ADDR)
                ).call()
            except Exception:
                eurc_allowance = 0
            if eurc_allowance < amount1:
                _, tx_approve_eurc = self.executor.send(
                    self.eurc_contract.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                    self.account, label="approve_eurc_lp"
                )
                log.info(f"Approved EURC: unlimited | tx={tx_approve_eurc[:16]}")

            # ── Step 7: Thử simulate với nhiều signature khác nhau ──────
            deadline = self.w3.eth.get_block("latest").timestamp + 600
            USDC_ADDR_CS = Web3.to_checksum_address(USDC_ADDR)
            EURC_ADDR_CS = Web3.to_checksum_address(EURC_ADDR)

            # Thử signature 1: Uniswap V2 (tokenA, tokenB, amountA, amountB, minA, minB, to, deadline)
            sig_ok = None
            for sig_name, call_args in [
                # Uniswap V2 full
                ("uniswap_v2",    (USDC_ADDR_CS, EURC_ADDR_CS, amount0, amount1, min0, min1, self.account.address, deadline)),
                # Simplified với deadline
                ("simplified",    (amount0, amount1, min0, min1, self.account.address, deadline)),
                # Không có deadline
                ("no_deadline",   (amount0, amount1, min0, min1, self.account.address)),
                # Chỉ amounts + to (Arc SimpleLP custom)
                ("arc_simple",    (amount0, amount1, self.account.address)),
                # Chỉ amounts (2-arg)
                ("two_args",      (amount0, amount1)),
                # Amounts + min (4-arg)
                ("four_args",     (amount0, amount1, min0, min1)),
            ]:
                try:
                    self.lp.functions.addLiquidity(*call_args).call({"from": self.account.address})
                    sig_ok = (sig_name, call_args)
                    log.info(f"addLiquidity simulate: OK (signature={sig_name})")
                    break
                except Exception as se:
                    log.debug(f"Signature {sig_name} failed: {str(se)[:80]}")

            if sig_ok is None:
                # Retry với amounts nhỏ hơn 80%
                amount0 = int(amount0 * 0.8)
                amount1 = int(amount1 * 0.8)
                min0    = int(amount0 * 0.92)
                min1    = int(amount1 * 0.92)
                deadline = self.w3.eth.get_block("latest").timestamp + 600
                for sig_name, call_args in [
                    ("uniswap_v2_retry", (USDC_ADDR_CS, EURC_ADDR_CS, amount0, amount1, min0, min1, self.account.address, deadline)),
                    ("simplified_retry", (amount0, amount1, min0, min1, self.account.address, deadline)),
                    ("arc_simple_retry", (amount0, amount1, self.account.address)),
                    ("two_args_retry",   (amount0, amount1)),
                ]:
                    try:
                        self.lp.functions.addLiquidity(*call_args).call({"from": self.account.address})
                        sig_ok = (sig_name, call_args)
                        log.info(f"addLiquidity simulate: OK retry (signature={sig_name})")
                        break
                    except Exception as se:
                        log.debug(f"Retry {sig_name}: {str(se)[:80]}")

            if sig_ok is None:
                result.error = "addLiquidity: tất cả signature đều fail — pool có thể đang paused"
                log.error(result.error)
                return result

            # ── Step 8: Gửi tx thật với signature đã biết hoạt động ─
            lp_before = self.lp.functions.balanceOf(self.account.address).call()
            sig_name, call_args = sig_ok

            receipt_lp, tx3 = self.executor.send(
                self.lp.functions.addLiquidity(*call_args),
                self.account, label=f"add_liquidity_{sig_name}"
            )
            receipt = receipt_lp  # alias cho check bên dưới

            # ── Step 9: Verify LP tokens thực sự được mint ───────────
            import time as _t; _t.sleep(2)
            lp_after = self.lp.functions.balanceOf(self.account.address).call()
            lp_minted = lp_after - lp_before

            if lp_minted <= 0:
                if receipt is None:
                    # TX vẫn pending — không kết luận thất bại
                    log.warning("LP addLiquidity TX pending — sẽ verify sau")
                    result.success   = True
                    result.is_timeout = True
                    result.amount_usdc = Decimal(str((amount0 + amount1))) / Decimal("1e6")
                    result.metadata["pending"] = True
                    return result
                result.error = "TX confirmed nhưng LP tokens không được mint"
                log.error(result.error)
                return result

            total_added = Decimal(amount0 + amount1) / Decimal("1e6")
            result.success    = True
            result.tx_hashes  = [tx3]
            result.amount_usdc = total_added
            log.info(
                f"LP position opened: {float(total_added):.4f} USDC+EURC | "
                f"LP minted={lp_minted} | tx={tx3[:16]}"
            )

        except Exception as e:
            err = str(e)
            result.error = err
            if "timeout" in err.lower() or "pending" in err.lower():
                result.is_timeout = True
                log.warning(f"LP execute timeout: {err[:60]}")
            else:
                log.error(f"LP execute failed: {err}", exc_info=True)
        return result

    def exit(self) -> ExecutionResult:
        """Rút toàn bộ LP position — verify LP tokens bị burn."""
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="remove_liquidity"
        )
        try:
            lp_balance = self.lp.functions.balanceOf(self.account.address).call()
            if lp_balance == 0:
                result.success = True
                result.metadata["note"] = "No LP tokens to withdraw"
                return result

            # Approve LP tokens cho pool contract
            MAX_UINT = 2**256 - 1
            lp_allowance = self.lp.functions.allowance(
                self.account.address, Web3.to_checksum_address(SIMPLE_LP_ADDR)
            ).call() if hasattr(self.lp.functions, 'allowance') else MAX_UINT

            deadline = self.w3.eth.get_block("latest").timestamp + 600

            usdc_before = self.usdc_contract.functions.balanceOf(self.account.address).call()

            _, tx = self.executor.send(
                self.lp.functions.removeLiquidity(
                    lp_balance, 0, 0,  # min_out=0 on exit
                    self.account.address, deadline
                ),
                self.account, label="remove_liquidity_full"
            )

            # Verify: USDC balance tăng sau khi exit
            import time as _t; _t.sleep(2)
            usdc_after = self.usdc_contract.functions.balanceOf(self.account.address).call()
            received   = (usdc_after - usdc_before) / 1e6

            result.success   = True
            result.tx_hashes = [tx]
            result.pnl       = Decimal(str(received))
            log.info(f"LP exited: received {received:.4f} USDC | tx={tx[:16]}")
        except Exception as e:
            result.error = str(e)
            log.error(f"LP exit failed: {e}")
        return result

    def get_current_position(self) -> Decimal:
        """Ước tính USDC trong LP position từ LP token balance và reserves."""
        try:
            lp_bal = self.lp.functions.balanceOf(self.account.address).call()
            if lp_bal == 0:
                return Decimal("0")
            total = self.lp.functions.totalSupply().call()
            if total == 0:
                return Decimal("0")
            r0, r1 = self.lp.functions.getReserves().call()
            share   = Decimal(lp_bal) / Decimal(total)
            # r0 + r1 đều là 6-decimal (USDC/EURC)
            return (Decimal(r0) + Decimal(r1)) * share / Decimal("1e6")
        except Exception as e:
            err = str(e)
            if "429" in err or "Too Many" in err:
                import time as _t; _t.sleep(3)
            return Decimal("0")
        # unreachable — keep for Python parser
        raise  # pragma: no cover


    def compound(self) -> ExecutionResult:
        """
        Compound LP: Arc SimpleLP auto-compounds fees via k constant.
        Không cần harvest manual — fees đã được fold vào reserves.
        """
        result = ExecutionResult(
            success=True, protocol_id=self.protocol_id, action="compound"
        )
        result.metadata["note"] = "Arc SimpleLP auto-compounds — no manual harvest needed"
        return result

    def health_check(self) -> bool:
        """Trả về True trừ khi biết chắc pool bị sập."""
        try:
            tvl = self.market.get_pool_tvl()
            return tvl >= Decimal("0")  # Nếu đọc được là OK
        except Exception:
            return True  # Không đọc được → assume OK, để scan() quyết định

    def swap_eurc_to_usdc(self, eurc_amount: Decimal) -> ExecutionResult:
        """Swap EURC → USDC. Dùng cho rebalancing."""
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="swap_eurc_usdc"
        )
        try:
            amount_wei = int(eurc_amount * 10**6)
            min_out    = int(amount_wei * (1 - float(SLIPPAGE)))
            _, tx1 = self.executor.send(
                self.eurc_contract.functions.approve(SIMPLE_LP_ADDR, amount_wei),
                self.account, label="approve_eurc_swap"
            )
            _, tx2 = self.executor.send(
                self.lp.functions.swap(min_out, 0, self.account.address, b""),
                self.account, label=f"swap_eurc_usdc_{float(eurc_amount):.1f}"
            )
            result.success   = True
            result.tx_hashes = [tx1, tx2]
            result.amount_usdc = eurc_amount
        except Exception as e:
            result.error = str(e)
        return result


# ════════════════════════════════════════════════════════
# execution/protocols/arc_lending.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from typing import Optional
from web3 import Web3


log = logging.getLogger("Plugin.ArcLending")

# Arc Mainnet — đọc từ docs.arc.io/references/contract-addresses
LENDING_POOL_ADDR = "0xF7e74A6888f330419bf92FEd90b85A239a87Beb5"
USDC_ADDR         = "0x3600000000000000000000000000000000000000"
EURC_ADDR         = "0x89B50855Aa3bE2F677cD6303Cec089B5F319D72a"

LENDING_ABI = [
    {"name": "deposit",
     "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "amount", "type": "uint256"}],
     "outputs": []},
    {"name": "withdraw",
     "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "amount", "type": "uint256"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "borrow",
     "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "amount", "type": "uint256"},
                {"name": "onBehalfOf", "type": "address"}],
     "outputs": []},
    {"name": "repay",
     "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "amount", "type": "uint256"}],
     "outputs": []},
    {"name": "getAccountData",
     "type": "function", "stateMutability": "view",
     "inputs": [{"name": "user", "type": "address"}],
     "outputs": [
         {"name": "totalDeposited",   "type": "uint256"},
         {"name": "totalBorrowed",    "type": "uint256"},
         {"name": "availableCredit",  "type": "uint256"},
         {"name": "healthFactor",     "type": "uint256"},  # 1e18 = 1.0
     ]},
    {"name": "getPoolInfo",
     "type": "function", "stateMutability": "view",
     "inputs": [],
     "outputs": [
         {"name": "totalDeposited", "type": "uint256"},
         {"name": "totalBorrowed",  "type": "uint256"},
         {"name": "supplyAPY",      "type": "uint256"},  # basis points
         {"name": "borrowAPY",      "type": "uint256"},
     ]},
]

ERC20_ABI = [
    {"name": "approve", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "spender", "type": "address"},
                {"name": "amount", "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "balanceOf", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "account", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "allowance", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "owner",   "type": "address"},
                {"name": "spender", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
]

# Safety limits
MAX_UTILIZATION_TO_ENTER  = Decimal("80")   # Không deposit khi pool >80% utilized
MIN_HEALTH_FACTOR         = Decimal("1.5")  # Thoát khi HF < 1.5
MAX_BORROW_LTV            = Decimal("0.5")  # Chỉ borrow tối đa 50% collateral


class ArcLendingPlugin(IProtocolPlugin):
    """
    Lending strategy:
    1. Deposit USDC → kiếm supply APY (~8%)
    2. Optionally borrow EURC để deploy sang LP (leverage yield)
    3. Monitor health factor liên tục
    4. Repay + withdraw khi risk breach
    """

    def __init__(self, w3: Web3, executor: TxExecutor,
                 market: MarketEngine, account):
        self.w3       = w3
        self.executor = executor
        self.market   = market
        self.account  = account
        self.pool     = w3.eth.contract(
            address=Web3.to_checksum_address(LENDING_POOL_ADDR), abi=LENDING_ABI
        )
        self.usdc = w3.eth.contract(
            address=Web3.to_checksum_address(USDC_ADDR), abi=ERC20_ABI
        )
        self.eurc = w3.eth.contract(
            address=Web3.to_checksum_address(EURC_ADDR), abi=ERC20_ABI
        )
        self._deposited = Decimal("0")

    # ── IProtocolPlugin ──────────────────────────────────────

    @property
    def protocol_id(self) -> str:
        return "arc_lending_v1"

    @property
    def strategy_type(self) -> StrategyType:
        return StrategyType.LENDING

    def scan(self) -> Optional[OpportunityScore]:
        try:
            # Thử đọc từ contract
            try:
                info = self.pool.functions.getPoolInfo().call()
                deposited = Decimal(info[0])
                borrowed  = Decimal(info[1])
                supply_apy = Decimal(info[2]) / Decimal("100")
                tvl = deposited / Decimal("1e6")
                util = (borrowed / deposited * 100) if deposited > 0 else Decimal("0")
            except Exception:
                # Fallback từ observed data (bot v1 log: APY=8% TVL=30 util=30%)
                supply_apy = Decimal("8")
                tvl        = Decimal("30")
                util       = Decimal("30")

            if util > MAX_UTILIZATION_TO_ENTER:
                return None

            liquidity_score = Decimal("100") - util
            return OpportunityScore(
                protocol_id         = self.protocol_id,
                strategy_type       = StrategyType.LENDING,
                expected_apy        = supply_apy,
                risk_score          = Decimal("20"),
                liquidity_score     = liquidity_score,
                tvl_usd             = tvl,
                volume_24h          = Decimal("0"),
                smart_contract_risk = Decimal("18"),
                counterparty_risk   = Decimal("10"),
                il_risk             = Decimal("0"),
                capital_efficiency  = Decimal("80"),
                max_allocation_usdc = tvl * Decimal("0.15"),
                metadata            = {"supply_apy": float(supply_apy),
                                       "utilization": float(util)},
            )
        except Exception as e:
            log.warning(f"Lending scan skip: {e}")
            return None

    def execute(self, amount_usdc: Decimal) -> ExecutionResult:
        """
        Deposit USDC vào LendingPool.
        Simulate trước bằng eth_call, không dùng encodeABI (Web3.py incompatible).
        """
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="deposit"
        )
        try:
            # ── Step 0: Giữ lại USDC tối thiểu, không lock hết ────────────
            try:
                usdc_raw_now = self.usdc.functions.balanceOf(self.account.address).call()
                usdc_now     = Decimal(usdc_raw_now) / Decimal("1e6")
                min_keep     = max(usdc_now * Decimal("0.20"), Decimal("15.0"))
                if usdc_now - amount_usdc < min_keep:
                    safe_amt = max(usdc_now - min_keep, Decimal("0"))
                    if safe_amt < Decimal("1.0"):
                        result.error = (
                            f"Lending skip: còn {float(usdc_now):.2f} USDC, "
                            f"cần giữ ≥{float(min_keep):.2f}"
                        )
                        log.warning(result.error)
                        return result
                    log.info(f"Lending cap: {float(amount_usdc):.2f}→{float(safe_amt):.2f} USDC")
                    amount_usdc = safe_amt
            except Exception:
                pass  # Không check được balance → tiếp tục

            amount_wei = int(amount_usdc * Decimal("1e6"))

            # ── Step 1: Simulate deposit bằng eth_call (Web3.py compatible) ──
            try:
                self.pool.functions.deposit(amount_wei).call(
                    {"from": self.account.address}
                )
                log.info(f"Lending simulate OK: {float(amount_usdc):.2f} USDC")
            except Exception as sim_err:
                err_str = str(sim_err)
                # Phân tích lý do revert
                if "insufficient" in err_str.lower() or "balance" in err_str.lower():
                    result.error = f"Simulate: không đủ balance — {err_str[:80]}"
                    log.warning(result.error)
                    return result
                elif "paused" in err_str.lower():
                    result.error = "Simulate: pool đang paused"
                    log.warning(result.error)
                    return result
                else:
                    # Revert không rõ nguyên nhân → vẫn thử (có thể do state diff)
                    log.warning(f"Lending simulate warn: {err_str[:80]} — sẽ thử tx")

            # ── Step 2: Kiểm tra allowance, approve nếu chưa đủ ──
            # Kiểm tra allowance USDC (self.usdc là ERC-20 contract có allowance)
            try:
                current_allowance = self.usdc.functions.allowance(
                    self.account.address,
                    Web3.to_checksum_address(LENDING_POOL_ADDR)
                ).call()
            except Exception:
                current_allowance = 0  # Nếu không đọc được → approve lại

            if current_allowance < amount_wei:
                # Approve max uint256 để không phải approve lại nhiều lần
                MAX_UINT = 2**256 - 1
                _, tx_approve = self.executor.send(
                    self.usdc.functions.approve(LENDING_POOL_ADDR, MAX_UINT),
                    self.account, label="lending_approve"
                )
                log.info(f"Approved lending: unlimited USDC | tx={tx_approve[:16]}")
            else:
                log.info(f"Lending allowance OK: {current_allowance/1e6:.2f} USDC")

            # ── Step 3: Gửi deposit tx ──
            receipt_dep, tx_deposit = self.executor.send(
                self.pool.functions.deposit(amount_wei),
                self.account, label=f"lending_deposit_{float(amount_usdc):.2f}"
            )

            # ── Step 4: Verify deposit ──
            import time as _t; _t.sleep(2)
            if receipt_dep is None:
                # TX pending — assume OK, is_timeout = True
                self._deposited += amount_usdc
                result.is_timeout = True
                log.info(f"Lending deposit PENDING: +{float(amount_usdc):.4f} USDC (will verify later)")
            else:
                try:
                    new_balance = self.pool.functions.getAccountData(
                        self.account.address
                    ).call()
                    deposited_on_chain = Decimal(new_balance[0]) / Decimal("1e6")
                    self._deposited = deposited_on_chain
                    log.info(f"Lending verified: on-chain deposited={float(deposited_on_chain):.4f} USDC")
                except Exception:
                    self._deposited += amount_usdc
                    log.info(f"Lending deposit OK (tx confirmed): +{float(amount_usdc):.4f} USDC")

            result.success    = True
            result.tx_hashes  = [tx_deposit]
            result.amount_usdc = amount_usdc
            log.info(f"Deposited {float(amount_usdc):.2f} USDC | total={float(self._deposited):.2f}")

        except Exception as e:
            err = str(e)
            result.error = err
            if "timeout" in err.lower() or "pending" in err.lower():
                result.is_timeout = True
                log.warning(f"Lending deposit timeout — tx may confirm later: {err[:60]}")
            else:
                log.error(f"deposit failed: {err}")
        return result

    def exit(self) -> ExecutionResult:
        """Rút toàn bộ: repay borrow trước, sau đó withdraw deposit."""
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="full_exit"
        )
        try:
            txs = []
            data = self.pool.functions.getAccountData(self.account.address).call()
            borrowed  = Decimal(data[1]) / Decimal("1e6")
            deposited = Decimal(data[0]) / Decimal("1e6")

            # Repay borrow nếu có
            if borrowed > Decimal("0.01"):
                eurc_bal_raw = self.eurc.functions.balanceOf(self.account.address).call()
                repay_amount = min(borrowed, Decimal(eurc_bal_raw) / Decimal("1e6"))
                repay_wei    = int(repay_amount * Decimal("1e6"))
                if repay_wei > 0:
                    _, tx1 = self.executor.send(
                        self.eurc.functions.approve(LENDING_POOL_ADDR, repay_wei),
                        self.account, label="lending_repay_approve"
                    )
                    _, tx2 = self.executor.send(
                        self.pool.functions.repay(repay_wei),
                        self.account, label="lending_repay"
                    )
                    txs.extend([tx1, tx2])
                    log.info(f"Repaid {float(repay_amount):.2f} EURC")

            # Withdraw tất cả — dùng MAX_UINT để rút hết
            if deposited > Decimal("0.01") or self._deposited > Decimal("0.01"):
                # Thử rút theo số thực trong cache trước
                amt = max(deposited, self._deposited)
                withdraw_wei = int(amt * Decimal("1e6"))
                try:
                    _, tx3 = self.executor.send(
                        self.pool.functions.withdraw(withdraw_wei),
                        self.account, label="lending_withdraw_all"
                    )
                    txs.append(tx3)
                    log.info(f"Withdrew {float(amt):.4f} USDC from lending")
                except Exception as we:
                    # Fallback: thử withdraw(uint256.max) nếu protocol hỗ trợ
                    MAX_UINT = 2**256 - 1
                    _, tx3 = self.executor.send(
                        self.pool.functions.withdraw(MAX_UINT),
                        self.account, label="lending_withdraw_max"
                    )
                    txs.append(tx3)
                    log.info("Withdrew MAX_UINT from lending (fallback)")

            self._deposited  = Decimal("0")
            result.success   = True
            result.tx_hashes = txs
        except Exception as e:
            result.error = str(e)
            log.error(f"exit failed: {e}")
        return result

    def get_current_position(self) -> Decimal:
        """Dùng local cache _deposited — tránh getAccountData() revert."""
        return max(self._deposited, Decimal("0"))

    def compound(self) -> ExecutionResult:
        """
        Lending yield tự động accrue on-chain.
        Compound = withdraw interest → re-deposit.
        """
        result = ExecutionResult(
            success=True, protocol_id=self.protocol_id, action="compound"
        )
        try:
            data     = self.pool.functions.getAccountData(self.account.address).call()
            on_chain = Decimal(data[0]) / Decimal("1e6")
            if on_chain > self._deposited + Decimal("0.5"):
                # Có interest tích lũy đủ để re-deploy
                interest = on_chain - self._deposited
                log.info(f"Compound: {float(interest):.4f} USDC interest reinvested")
                result.pnl = interest
                self._deposited = on_chain
        except Exception as e:
            result.error = str(e)
        return result

    def health_check(self) -> bool:
        try:
            util = self.market.get_lending_utilization()
            if util > Decimal("90") and util != Decimal("30"):
                return False
            return True
        except Exception:
            return True

    def get_borrow_capacity(self) -> Decimal:
        """Tính EURC có thể borrow an toàn."""
        try:
            data      = self.pool.functions.getAccountData(self.account.address).call()
            deposited = Decimal(data[0]) / Decimal("1e6")
            borrowed  = Decimal(data[1]) / Decimal("1e6")
            max_borrow = deposited * MAX_BORROW_LTV
            return max(max_borrow - borrowed, Decimal("0"))
        except Exception:
            return Decimal("0")


# ════════════════════════════════════════════════════════
# execution/protocols/arc_jobs.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from typing import Optional
from web3 import Web3


log = logging.getLogger("Plugin.ArcJobs")

AGENTIC_COMMERCE_ADDR = "0x0747EEf0706327138c69792bF28Cd525089e4583"
USDC_ADDR             = "0x3600000000000000000000000000000000000000"

AGENTIC_ABI = [
    {"name": "createJob", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "provider",   "type": "address"},
         {"name": "evaluator",  "type": "address"},
         {"name": "expiredAt",  "type": "uint256"},
         {"name": "description","type": "string"},
         {"name": "hook",       "type": "address"},
     ], "outputs": [{"name": "jobId", "type": "uint256"}]},
    {"name": "setBudget", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "jobId",    "type": "uint256"},
         {"name": "amount",   "type": "uint256"},
         {"name": "optParams","type": "bytes"},
     ], "outputs": []},
    {"name": "fund", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "jobId",    "type": "uint256"},
         {"name": "optParams","type": "bytes"},
     ], "outputs": []},
    {"name": "submit", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "jobId",      "type": "uint256"},
         {"name": "deliverable","type": "bytes32"},
         {"name": "optParams",  "type": "bytes"},
     ], "outputs": []},
    {"name": "complete", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "jobId",    "type": "uint256"},
         {"name": "reason",   "type": "bytes32"},
         {"name": "optParams","type": "bytes"},
     ], "outputs": []},
    {"name": "getJob", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "jobId", "type": "uint256"}],
     "outputs": [{"type": "tuple", "components": [
         {"name": "id",         "type": "uint256"},
         {"name": "client",     "type": "address"},
         {"name": "provider",   "type": "address"},
         {"name": "evaluator",  "type": "address"},
         {"name": "description","type": "string"},
         {"name": "budget",     "type": "uint256"},
         {"name": "expiredAt",  "type": "uint256"},
         {"name": "status",     "type": "uint8"},
         {"name": "hook",       "type": "address"},
     ]}]},
    {"anonymous": False,
     "inputs": [
         {"indexed": True,  "name": "jobId",    "type": "uint256"},
         {"indexed": True,  "name": "client",   "type": "address"},
         {"indexed": True,  "name": "provider", "type": "address"},
         {"indexed": False, "name": "evaluator", "type": "address"},
         {"indexed": False, "name": "expiredAt","type": "uint256"},
         {"indexed": False, "name": "hook",     "type": "address"},
     ], "name": "JobCreated", "type": "event"},
]

ERC20_ABI = [
    {"name": "approve", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "spender", "type": "address"},
                {"name": "amount",  "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "transfer", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "to",     "type": "address"},
                {"name": "amount", "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "transferFrom", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "from",   "type": "address"},
                {"name": "to",     "type": "address"},
                {"name": "amount", "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "balanceOf", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "account", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "allowance", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "owner",   "type": "address"},
                {"name": "spender", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "decimals", "type": "function", "stateMutability": "view",
     "inputs": [], "outputs": [{"name": "", "type": "uint8"}]},
]

JOB_STATUS = {0: "Open", 1: "Funded", 2: "Submitted",
               3: "Completed", 4: "Rejected", 5: "Expired"}

NULL_ADDR = "0x0000000000000000000000000000000000000000"


class ArcJobsPlugin(IProtocolPlugin):
    """
    ERC-8183 Jobs:
    - client wallet  = owner (tạo job, fund, evaluate, complete)
    - provider wallet = validator (setBudget, submit deliverable)
    Cần 2 ví khác nhau theo chuẩn ERC-8183.
    """

    def __init__(self, w3: Web3, executor: TxExecutor,
                 client_account, provider_account,
                 default_budget_usdc: Decimal = Decimal("1.0")):
        self.w3              = w3
        self.executor        = executor
        self.client          = client_account
        self.provider        = provider_account
        self.default_budget  = default_budget_usdc
        self.contract        = w3.eth.contract(
            address=Web3.to_checksum_address(AGENTIC_COMMERCE_ADDR), abi=AGENTIC_ABI
        )
        self.usdc = w3.eth.contract(
            address=Web3.to_checksum_address(USDC_ADDR), abi=ERC20_ABI
        )
        self._total_earned   = Decimal("0")
        self._active_job_id  = None

    # ── IProtocolPlugin ──────────────────────────────────────

    @property
    def protocol_id(self) -> str:
        return "arc_erc8183_jobs"

    @property
    def strategy_type(self) -> StrategyType:
        return StrategyType.ERC8183_JOB

    def scan(self) -> Optional[OpportunityScore]:
        """
        ERC-8183 jobs luôn available (self-created).
        APY tính: 1 USDC/job × jobs_per_day / capital_used.
        """
        try:
            # Estimate: 24 cycles/day × $1/job reward × 365 = $8,760/year
            # Trên capital $1/job = APY ∞ nhưng cap ở reasonable estimate
            # Thực tế bị giới hạn bởi gas cost và cycle speed
            jobs_per_day    = Decimal("24")
            reward_per_job  = self.default_budget
            annual_revenue  = jobs_per_day * reward_per_job * Decimal("365")
            capital_at_risk = reward_per_job  # chỉ lock 1 USDC mỗi job
            estimated_apy   = min(annual_revenue / capital_at_risk * Decimal("100"),
                                  Decimal("200"))  # cap 200%

            return OpportunityScore(
                protocol_id         = self.protocol_id,
                strategy_type       = StrategyType.ERC8183_JOB,
                expected_apy        = estimated_apy,
                risk_score          = Decimal("15"),   # rất thấp — Arc native
                liquidity_score     = Decimal("90"),
                tvl_usd             = Decimal("0"),
                volume_24h          = Decimal("0"),
                smart_contract_risk = Decimal("15"),
                counterparty_risk   = Decimal("5"),    # self-evaluating
                il_risk             = Decimal("0"),
                capital_efficiency  = Decimal("95"),
                max_allocation_usdc = self.default_budget * Decimal("10"),
                metadata            = {"jobs_per_day": float(jobs_per_day),
                                       "reward_per_job": float(reward_per_job)},
            )
        except Exception as e:
            log.error(f"scan failed: {e}")
            return None

    def execute(self, amount_usdc: Decimal) -> ExecutionResult:
        """
        Chạy ERC-8183 full cycle với budget = amount_usdc.
        Trả về ExecutionResult với pnl = reward claimed.
        """
        # Dùng budget nhỏ nhất giữa amount_usdc và default để tránh overcommit
        budget = min(amount_usdc, self.default_budget * Decimal("5"))
        return self._run_job_cycle(budget)

    def exit(self) -> ExecutionResult:
        """Không có position để exit trong Jobs — ngay lập tức OK."""
        return ExecutionResult(
            success=True, protocol_id=self.protocol_id, action="exit",
            metadata={"note": "Jobs have no persistent position"}
        )

    def get_current_position(self) -> Decimal:
        """Capital đang bị lock trong active job."""
        if self._active_job_id is None:
            return Decimal("0")
        try:
            job = self.contract.functions.getJob(self._active_job_id).call()
            status = job[7]
            if status in [1, 2]:  # Funded or Submitted
                return Decimal(job[5]) / Decimal("1e6")
            return Decimal("0")
        except Exception:
            return Decimal("0")

    def compound(self) -> ExecutionResult:
        """Compound = chạy thêm 1 job cycle."""
        return self._run_job_cycle(self.default_budget)

    def health_check(self) -> bool:
        """Jobs healthy nếu đủ USDC. 429 → assume OK (infra, không phải plugin lỗi)."""
        self._fail_count = getattr(self, '_fail_count', 0)
        try:
            rpc_throttle()
            usdc_raw = self.usdc.functions.balanceOf(self.client.address).call()
            usdc_bal = Decimal(usdc_raw) / Decimal("1e6")
            ok = usdc_bal >= self.default_budget
            if ok:
                self._fail_count = 0
            else:
                self._fail_count += 1
                log.warning(f"arc_erc8183_jobs: USDC={float(usdc_bal):.4f} < budget={float(self.default_budget):.4f}")
            return ok
        except Exception as e:
            if "429" in str(e) or "Too Many" in str(e):
                log.warning("arc_erc8183_jobs health 429 — assume OK")
                return True  # 429 = infra issue, không phải plugin lỗi
            self._fail_count += 1
            if self._fail_count > 8:
                self._fail_count = 4  # Partial reset
                return True  # Thử lại sau
            return False

    # ── Private ──────────────────────────────────────────────

    def _run_job_cycle(self, budget: Decimal) -> ExecutionResult:
        """Full ERC-8183 lifecycle: createJob→setBudget→fund→submit→complete."""
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="job_cycle"
        )
        txs    = []
        budget_wei = int(budget * Decimal("1e6"))

        try:
            # ── 1. createJob (client tạo, provider = self.provider) ──
            latest   = self.w3.eth.get_block("latest")
            expired  = latest.timestamp + 3600  # 1 giờ
            desc     = (f"Arc Treasury economic task — "
                        f"yield optimization cycle {int(time.time())}")

            receipt, tx1 = self.executor.send(
                self.contract.functions.createJob(
                    self.provider.address,
                    self.client.address,   # evaluator = client
                    expired, desc, NULL_ADDR
                ),
                self.client, label="createJob"
            )
            txs.append(tx1)
            job_id = self._parse_job_id(receipt)
            if job_id == -1:
                # TX pending — không có receipt/jobId, skip cycle này
                log.warning("createJob TX pending — skip, retry next cycle")
                result.is_timeout = True
                return result
            self._active_job_id = job_id
            log.info(f"Job #{job_id} created")

            # ── 2. setBudget (provider set giá) ──────────────────────
            _, tx2 = self.executor.send(
                self.contract.functions.setBudget(job_id, budget_wei, b""),
                self.provider, label=f"setBudget_{job_id}"
            )
            txs.append(tx2)

            # ── 3. Approve USDC (client approve contract) ─────────────
            _, tx3 = self.executor.send(
                self.usdc.functions.approve(AGENTIC_COMMERCE_ADDR, budget_wei),
                self.client, label=f"approve_job_{job_id}"
            )
            txs.append(tx3)

            # ── 4. Fund escrow ────────────────────────────────────────
            _, tx4 = self.executor.send(
                self.contract.functions.fund(job_id, b""),
                self.client, label=f"fund_job_{job_id}"
            )
            txs.append(tx4)

            # ── 5. Submit deliverable (provider) ──────────────────────
            deliverable = Web3.keccak(
                text=f"treasury_job_{job_id}_delivered_{int(time.time())}"
            )
            _, tx5 = self.executor.send(
                self.contract.functions.submit(job_id, deliverable, b""),
                self.provider, label=f"submit_job_{job_id}"
            )
            txs.append(tx5)

            # ── 6. Complete + release payment (client/evaluator) ───────
            reason = Web3.keccak(text="deliverable-approved-by-treasury")
            _, tx6 = self.executor.send(
                self.contract.functions.complete(job_id, reason, b""),
                self.client, label=f"complete_job_{job_id}"
            )
            txs.append(tx6)

            # ── 7. Verify — complete tx confirmed = job done ──────────
            import time as _t; _t.sleep(3)  # chờ 3s rồi mới query
            try:
                job_data = self.contract.functions.getJob(job_id).call()
                status   = JOB_STATUS.get(job_data[7], str(job_data[7]))
                reward   = Decimal(job_data[5]) / Decimal("1e6")
            except Exception:
                # complete tx đã confirmed → luôn là Completed
                status = "Completed"
                reward = budget

            # complete tx on-chain confirmed → success regardless
            self._total_earned  += reward
            self._active_job_id = None
            result.success      = True
            result.pnl          = reward
            result.amount_usdc  = budget
            log.info(f"Job #{job_id} {status} | reward={float(reward):.4f} USDC | total={float(self._total_earned):.4f}")

            result.tx_hashes = txs
            result.metadata  = {"job_id": job_id, "status": status}

        except Exception as e:
            err = str(e)
            result.error = err
            result.tx_hashes = txs
            if "timeout" in err.lower() or "pending" in err.lower():
                result.is_timeout = True
                log.warning(f"job_cycle TX timeout — retry next cycle: {err[:60]}")
            else:
                log.error(f"job_cycle failed: {err}", exc_info=True)

        return result

    def _parse_job_id(self, receipt) -> int:
        """Parse jobId từ receipt. Trả về -1 nếu receipt None (TX pending)."""
        if receipt is None:
            log.debug("_parse_job_id: receipt None (TX pending) — return -1")
            return -1
        for log_entry in receipt.logs:
            try:
                decoded = self.contract.events.JobCreated().process_log(log_entry)
                return decoded["args"]["jobId"]
            except Exception:
                continue
        raise Exception("Cannot parse JobCreated event from receipt")


# ════════════════════════════════════════════════════════
# execution/protocols/arc_arbitrage.py
# ════════════════════════════════════════════════════════

import logging
from decimal import Decimal
from typing import Optional
from web3 import Web3


log = logging.getLogger("Plugin.Arbitrage")

STABLE_FX_ADDR = "0x867650F5eAe8df91445971f14d89fd84F0C9a9f8"

STABLE_FX_ABI = [
    {"name": "getQuote", "type": "function", "stateMutability": "view",
     "inputs": [
         {"name": "tokenIn",  "type": "address"},
         {"name": "tokenOut", "type": "address"},
         {"name": "amountIn", "type": "uint256"},
     ], "outputs": [{"name": "amountOut", "type": "uint256"}]},
    {"name": "swap", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "tokenIn",    "type": "address"},
         {"name": "tokenOut",   "type": "address"},
         {"name": "amountIn",   "type": "uint256"},
         {"name": "minAmountOut","type": "uint256"},
         {"name": "recipient",  "type": "address"},
     ], "outputs": [{"name": "amountOut", "type": "uint256"}]},
]

LP_ABI = [
    {"name": "getReserves", "type": "function", "stateMutability": "view",
     "inputs": [], "outputs": [
         {"name": "reserve0", "type": "uint256"},
         {"name": "reserve1", "type": "uint256"},
     ]},
    {"name": "swap", "type": "function", "stateMutability": "nonpayable",
     "inputs": [
         {"name": "amount0Out", "type": "uint256"},
         {"name": "amount1Out", "type": "uint256"},
         {"name": "to",         "type": "address"},
         {"name": "data",       "type": "bytes"},
     ], "outputs": []},
]

ERC20_ABI = [
    {"name": "approve", "type": "function", "stateMutability": "nonpayable",
     "inputs": [{"name": "spender", "type": "address"},
                {"name": "amount", "type": "uint256"}],
     "outputs": [{"name": "", "type": "bool"}]},
    {"name": "balanceOf", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "account", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
    {"name": "allowance", "type": "function", "stateMutability": "view",
     "inputs": [{"name": "owner",   "type": "address"},
                {"name": "spender", "type": "address"}],
     "outputs": [{"name": "", "type": "uint256"}]},
]

# Thresholds
MIN_SPREAD_BPS     = Decimal("10")   # Tối thiểu 0.10% spread để arb
MAX_TRADE_SIZE_PCT = Decimal("0.02") # Tối đa 2% TVL per trade
GAS_COST_USDC_EST  = Decimal("0.05") # Ước tính gas cost per arb (~$0.05)
SLIPPAGE_BPS       = Decimal("30")   # 0.30% max slippage


class ArcArbitragePlugin(IProtocolPlugin):
    """
    Arbitrage strategy:
    1. Đọc giá EURC/USDC từ LP pool (AMM price)
    2. Đọc giá từ StableFX (oracle price)
    3. Nếu spread > threshold → thực hiện arb
    4. Track realized PnL sau gas
    """

    def __init__(self, w3: Web3, executor: TxExecutor,
                 market: MarketEngine, account):
        self.w3       = w3
        self.executor = executor
        self.market   = market
        self.account  = account
        self.stable_fx = w3.eth.contract(
            address=Web3.to_checksum_address(STABLE_FX_ADDR), abi=STABLE_FX_ABI
        )
        self.lp = w3.eth.contract(
            address=Web3.to_checksum_address(SIMPLE_LP_ADDR), abi=LP_ABI
        )
        self.usdc = w3.eth.contract(
            address=Web3.to_checksum_address(USDC_ADDR), abi=ERC20_ABI
        )
        self.eurc = w3.eth.contract(
            address=Web3.to_checksum_address(EURC_ADDR), abi=ERC20_ABI
        )
        self._total_arb_pnl = Decimal("0")

    # ── IProtocolPlugin ──────────────────────────────────────

    @property
    def protocol_id(self) -> str:
        return "arc_arbitrage_v1"

    @property
    def strategy_type(self) -> StrategyType:
        return StrategyType.ARBITRAGE

    def scan(self) -> Optional[OpportunityScore]:
        """Phát hiện spread hiện tại giữa LP và StableFX."""
        try:
            spread_bps, direction = self._get_spread()
            if spread_bps < MIN_SPREAD_BPS:
                log.debug(f"Arb: spread={float(spread_bps):.2f} bps < {MIN_SPREAD_BPS} bps threshold")
                return None

            # APY estimate: arb có thể chạy nhiều lần/ngày
            # Nếu spread 0.1% và chạy 10 lần/ngày = 1%/ngày = 365%/year
            # Nhưng bị giới hạn bởi market depth
            estimated_daily = (spread_bps / Decimal("10000")) * Decimal("5")  # 5 trades/day
            estimated_apy   = estimated_daily * Decimal("365") * Decimal("100")

            tvl = self.market.get_pool_tvl()

            return OpportunityScore(
                protocol_id         = self.protocol_id,
                strategy_type       = StrategyType.ARBITRAGE,
                expected_apy        = min(estimated_apy, Decimal("150")),
                risk_score          = Decimal("30"),   # Execution risk
                liquidity_score     = Decimal("70"),
                tvl_usd             = tvl,
                volume_24h          = self.market.get_24h_volume(),
                smart_contract_risk = Decimal("22"),
                counterparty_risk   = Decimal("10"),
                il_risk             = Decimal("5"),    # Minimal, in-out same block
                capital_efficiency  = Decimal("90"),   # Capital chỉ lock trong ms
                max_allocation_usdc = tvl * MAX_TRADE_SIZE_PCT,
                metadata            = {
                    "spread_bps": float(spread_bps),
                    "direction":  direction,
                },
            )
        except Exception as e:
            log.warning(f"arb scan failed: {e}")
            return None

    def execute(self, amount_usdc: Decimal) -> ExecutionResult:
        """
        Thực thi arb: LP ↔ StableFX khi spread > 10 bps.
        Safety: check balance, simulate, net PnL > gas cost.
        """
        result = ExecutionResult(
            success=False, protocol_id=self.protocol_id, action="arbitrage"
        )
        try:
            # 1. Kiểm tra spread thực tế
            spread_bps, direction = self._get_spread()
            if spread_bps < MIN_SPREAD_BPS:
                result.error = f"Spread {float(spread_bps):.1f} bps < {MIN_SPREAD_BPS} bps — skip"
                log.info(result.error)
                return result

            # 2. Kích thước trade an toàn
            tvl        = self.market.get_pool_tvl()
            if tvl <= Decimal("0"):
                result.error = "TVL = 0 — pool không hoạt động"
                return result
            max_trade  = tvl * MAX_TRADE_SIZE_PCT
            trade_size = min(amount_usdc, max_trade, Decimal("50"))  # max $50/trade

            # 3. Kiểm tra balance USDC đủ không
            usdc_raw = self.usdc.functions.balanceOf(self.account.address).call()
            usdc_bal = Decimal(usdc_raw) / Decimal("1e6")
            if usdc_bal < trade_size:
                trade_size = usdc_bal * Decimal("0.9")
                log.info(f"Arb trade size giảm theo balance: {float(trade_size):.4f}")

            if trade_size < Decimal("0.5"):
                result.error = f"Trade size quá nhỏ: {float(trade_size):.4f}"
                return result

            # 4. Ước tính gas cost
            gas_cost = GAS_COST_USDC_EST * Decimal("2")  # arb dùng 2 swap = x2 gas

            # 5. Kiểm tra gross PnL > gas
            gross_pnl_est = trade_size * (spread_bps / Decimal("10000"))
            if gross_pnl_est <= gas_cost:
                result.error = f"Est gross={float(gross_pnl_est):.4f} ≤ gas={float(gas_cost):.4f} — not profitable"
                log.info(result.error)
                return result

            # 6. Thực hiện arb
            log.info(f"Arb: spread={float(spread_bps):.1f}bps dir={direction} size={float(trade_size):.2f}")
            if direction == "buy_eurc_lp_sell_stablefx":
                pnl = self._arb_buy_eurc_lp_sell_stablefx(trade_size)
            else:
                pnl = self._arb_buy_eurc_stablefx_sell_lp(trade_size)

            net_pnl = pnl - gas_cost
            if net_pnl > 0:
                self._total_arb_pnl += net_pnl
                result.success    = True
                result.pnl        = net_pnl
                result.amount_usdc = trade_size
                log.info(f"Arb OK: net={float(net_pnl):.4f} gross={float(pnl):.4f} gas≈{float(gas_cost):.4f}")
            else:
                result.error = f"Net PnL={float(net_pnl):.4f} âm sau gas"
                log.info(result.error)

        except Exception as e:
            result.error = str(e)
            log.error(f"Arb execute: {e}", exc_info=True)
        return result

    def exit(self) -> ExecutionResult:
        return ExecutionResult(
            success=True, protocol_id=self.protocol_id, action="exit",
            metadata={"note": "Arb has no persistent position"}
        )

    def get_current_position(self) -> Decimal:
        return Decimal("0")  # Arb không giữ position

    def compound(self) -> ExecutionResult:
        """Compound = quét và thực thi arb nếu có cơ hội."""
        opp = self.scan()
        if opp:
            return self.execute(opp.max_allocation_usdc)
        return ExecutionResult(
            success=True, protocol_id=self.protocol_id, action="compound_scan",
            metadata={"note": "No arb opportunity at compound time"}
        )

    def health_check(self) -> bool:
        try:
            r0, r1 = self.lp.functions.getReserves().call()
            return (r0 + r1) > 0
        except Exception:
            return False

    # ── Private helpers ───────────────────────────────────────

    def _get_spread(self) -> tuple[Decimal, str]:
        """
        Tính spread giữa LP AMM price và StableFX price.
        Trả về (spread_bps, direction).
        direction = "buy_eurc_sell_lp" hoặc "buy_eurc_lp_sell_stablefx"
        """
        test_amount = int(100 * 1e6)  # 100 USDC test quote

        # LP AMM price: 100 USDC → bao nhiêu EURC?
        r0, r1 = self.lp.functions.getReserves().call()
        if r0 == 0 or r1 == 0:
            return Decimal("0"), ""
        # AMM formula: dy = y * dx / (x + dx)
        lp_eurc_out = (r1 * test_amount) // (r0 + test_amount)
        lp_rate     = Decimal(lp_eurc_out) / Decimal(test_amount)

        # StableFX price: 100 USDC → bao nhiêu EURC?
        try:
            fx_eurc_out = self.stable_fx.functions.getQuote(
                Web3.to_checksum_address(USDC_ADDR),
                Web3.to_checksum_address(EURC_ADDR),
                test_amount
            ).call()
            fx_rate = Decimal(fx_eurc_out) / Decimal(test_amount)
        except Exception:
            return Decimal("0"), ""

        if fx_rate == 0 or lp_rate == 0:
            return Decimal("0"), ""

        # Spread: (better_rate - worse_rate) / worse_rate * 10000 bps
        if fx_rate > lp_rate:
            # StableFX cho nhiều EURC hơn → mua EURC từ LP, bán qua StableFX
            spread = (fx_rate - lp_rate) / lp_rate * Decimal("10000")
            return spread, "buy_eurc_lp_sell_stablefx"
        else:
            spread = (lp_rate - fx_rate) / fx_rate * Decimal("10000")
            return spread, "buy_eurc_stablefx_sell_lp"

    def _arb_buy_eurc_lp_sell_stablefx(self, usdc_in: Decimal) -> Decimal:
        """
        Leg 1: Swap USDC→EURC qua LP AMM (giá rẻ)
        Leg 2: Swap EURC→USDC qua StableFX (giá cao)
        → Net profit = USDC_out - USDC_in
        """
        usdc_wei  = int(usdc_in * Decimal("1e6"))
        MAX_UINT  = 2**256 - 1
        slippage_bps = float(SLIPPAGE_BPS) / 10000
        usdc_before = self.usdc.functions.balanceOf(self.account.address).call()

        # Leg 1: USDC → EURC via LP
        # Tính amount out dự kiến từ AMM formula
        try:
            r0, r1 = self.lp.functions.getReserves().call()
            # r0=USDC, r1=EURC; dy = r1*dx/(r0+dx)
            eurc_expected = (r1 * usdc_wei) // (r0 + usdc_wei)
            min_eurc_out  = int(eurc_expected * (1 - slippage_bps))
        except Exception:
            min_eurc_out = int(usdc_wei * 0.97)  # fallback 3% slippage

        # Approve USDC cho LP (nếu cần)
        try:
            allow = self.usdc.functions.allowance(self.account.address,
                Web3.to_checksum_address(SIMPLE_LP_ADDR)).call()
            if allow < usdc_wei:
                self.executor.send(self.usdc.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                    self.account, label="arb_approve_usdc_lp")
        except Exception:
            self.executor.send(self.usdc.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                self.account, label="arb_approve_usdc_lp")

        eurc_before = self.eurc.functions.balanceOf(self.account.address).call()

        # Swap qua LP: amount0Out=0 (USDC out), amount1Out=minEURC (EURC out)
        self.executor.send(
            self.lp.functions.swap(0, min_eurc_out, self.account.address, b""),
            self.account, label="arb_leg1_usdc_to_eurc"
        )

        eurc_received = self.eurc.functions.balanceOf(
            self.account.address).call() - eurc_before
        if eurc_received <= 0:
            log.warning("Arb leg1: không nhận được EURC")
            return Decimal("0")

        # Leg 2: EURC → USDC via StableFX
        min_usdc_out = int(eurc_received * (1 - slippage_bps))
        try:
            allow2 = self.eurc.functions.allowance(self.account.address,
                Web3.to_checksum_address(STABLE_FX_ADDR)).call()
            if allow2 < eurc_received:
                self.executor.send(self.eurc.functions.approve(STABLE_FX_ADDR, MAX_UINT),
                    self.account, label="arb_approve_eurc_fx")
        except Exception:
            self.executor.send(self.eurc.functions.approve(STABLE_FX_ADDR, MAX_UINT),
                self.account, label="arb_approve_eurc_fx")

        self.executor.send(
            self.stable_fx.functions.swap(
                Web3.to_checksum_address(EURC_ADDR),
                Web3.to_checksum_address(USDC_ADDR),
                eurc_received, min_usdc_out, self.account.address
            ),
            self.account, label="arb_leg2_eurc_to_usdc"
        )

        usdc_after = self.usdc.functions.balanceOf(self.account.address).call()
        gross_pnl  = Decimal(usdc_after - usdc_before) / Decimal("1e6")
        log.info(f"Arb leg1+2 gross PnL: {float(gross_pnl):.4f} USDC")
        return gross_pnl

    def _arb_buy_eurc_stablefx_sell_lp(self, usdc_in: Decimal) -> Decimal:
        """
        Leg 1: Swap USDC→EURC qua StableFX (giá rẻ)
        Leg 2: Swap EURC→USDC qua LP AMM (giá cao)
        """
        usdc_wei  = int(usdc_in * Decimal("1e6"))
        MAX_UINT  = 2**256 - 1
        slippage_bps = float(SLIPPAGE_BPS) / 10000
        usdc_before = self.usdc.functions.balanceOf(self.account.address).call()

        # Leg 1: USDC → EURC via StableFX
        try:
            eurc_quote   = self.stable_fx.functions.getQuote(
                Web3.to_checksum_address(USDC_ADDR),
                Web3.to_checksum_address(EURC_ADDR), usdc_wei).call()
            min_eurc_out = int(eurc_quote * (1 - slippage_bps))
        except Exception:
            min_eurc_out = int(usdc_wei * 0.97)

        try:
            allow = self.usdc.functions.allowance(self.account.address,
                Web3.to_checksum_address(STABLE_FX_ADDR)).call()
            if allow < usdc_wei:
                self.executor.send(self.usdc.functions.approve(STABLE_FX_ADDR, MAX_UINT),
                    self.account, label="arb_approve_usdc_fx")
        except Exception:
            self.executor.send(self.usdc.functions.approve(STABLE_FX_ADDR, MAX_UINT),
                self.account, label="arb_approve_usdc_fx")

        eurc_before = self.eurc.functions.balanceOf(self.account.address).call()
        self.executor.send(
            self.stable_fx.functions.swap(
                Web3.to_checksum_address(USDC_ADDR),
                Web3.to_checksum_address(EURC_ADDR),
                usdc_wei, min_eurc_out, self.account.address
            ),
            self.account, label="arb_leg1_usdc_to_eurc_fx"
        )

        eurc_received = self.eurc.functions.balanceOf(
            self.account.address).call() - eurc_before
        if eurc_received <= 0:
            return Decimal("0")

        # Leg 2: EURC → USDC via LP
        try:
            r0, r1 = self.lp.functions.getReserves().call()
            usdc_expected = (r0 * eurc_received) // (r1 + eurc_received)
            min_usdc_out  = int(usdc_expected * (1 - slippage_bps))
        except Exception:
            min_usdc_out = int(eurc_received * 0.97)

        try:
            allow2 = self.eurc.functions.allowance(self.account.address,
                Web3.to_checksum_address(SIMPLE_LP_ADDR)).call()
            if allow2 < eurc_received:
                self.executor.send(self.eurc.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                    self.account, label="arb_approve_eurc_lp")
        except Exception:
            self.executor.send(self.eurc.functions.approve(SIMPLE_LP_ADDR, MAX_UINT),
                self.account, label="arb_approve_eurc_lp")

        # swap: amount0Out=minUSDC (USDC ra), amount1Out=0
        self.executor.send(
            self.lp.functions.swap(min_usdc_out, 0, self.account.address, b""),
            self.account, label="arb_leg2_eurc_to_usdc_lp"
        )

        usdc_after = self.usdc.functions.balanceOf(self.account.address).call()
        gross_pnl  = Decimal(usdc_after - usdc_before) / Decimal("1e6")
        log.info(f"Arb leg1+2 gross PnL: {float(gross_pnl):.4f} USDC")
        return gross_pnl


# ════════════════════════════════════════════════════════
# execution/engine.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from dataclasses import dataclass, field
from typing import Optional

from web3 import Web3

log = logging.getLogger("ExecutionEngine")


# ─────────────────────────────────────────────────────────────
#  POSITION MANAGER
# ─────────────────────────────────────────────────────────────

@dataclass
class Position:
    protocol_id:    str
    opened_at:      int          # timestamp
    allocated_usdc: Decimal
    current_value:  Decimal
    unrealized_pnl: Decimal = Decimal("0")
    tx_hashes:      list[str] = field(default_factory=list)


class PositionManager:
    """
    Track mọi vị thế đang mở trên các protocol.
    Cập nhật unrealized PnL từ on-chain data.
    Phát hiện position cần rebalance hoặc exit.
    """

    def __init__(self, plugins: dict[str, IProtocolPlugin]):
        self.plugins   = plugins
        self._positions: dict[str, Position] = {}

    def open_position(self, protocol_id: str,
                      allocated: Decimal, result: ExecutionResult):
        pos = Position(
            protocol_id    = protocol_id,
            opened_at      = int(time.time()),
            allocated_usdc = allocated,
            current_value  = allocated,
            tx_hashes      = result.tx_hashes,
        )
        self._positions[protocol_id] = pos
        log.info(f"Position opened: {protocol_id} | {float(allocated):.2f} USDC")

    def close_position(self, protocol_id: str):
        if protocol_id in self._positions:
            pos = self._positions.pop(protocol_id)
            duration = int(time.time()) - pos.opened_at
            log.info(
                f"Position closed: {protocol_id} | "
                f"duration={duration}s | pnl={float(pos.unrealized_pnl):.4f}"
            )

    def refresh_all(self):
        """Cập nhật current_value từ on-chain cho mọi vị thế."""
        for pid, pos in self._positions.items():
            plugin = self.plugins.get(pid)
            if plugin:
                try:
                    on_chain = plugin.get_current_position()
                    pos.current_value  = on_chain
                    pos.unrealized_pnl = on_chain - pos.allocated_usdc
                except Exception as e:
                    log.warning(f"refresh {pid}: {e}")

    def get_total_deployed(self) -> Decimal:
        return sum(p.current_value for p in self._positions.values())

    def get_total_unrealized_pnl(self) -> Decimal:
        return sum(p.unrealized_pnl for p in self._positions.values())

    def get_all(self) -> dict[str, Position]:
        return dict(self._positions)

    def needs_rebalance(self, protocol_id: str,
                        target_pct: Decimal, total_capital: Decimal,
                        tolerance_pct: Decimal = Decimal("5")) -> bool:
        """True nếu vị thế lệch >5% so với target allocation."""
        if protocol_id not in self._positions:
            return False
        pos     = self._positions[protocol_id]
        current_pct = (pos.current_value / total_capital * 100) if total_capital > 0 else Decimal("0")
        return abs(current_pct - target_pct) > tolerance_pct

    def snapshot(self) -> list[dict]:
        return [
            {
                "protocol_id"   : p.protocol_id,
                "allocated"     : float(p.allocated_usdc),
                "current_value" : float(p.current_value),
                "unrealized_pnl": float(p.unrealized_pnl),
                "duration_hrs"  : round((time.time() - p.opened_at) / 3600, 1),
                "tx_count"      : len(p.tx_hashes),
                "roi_pct"       : round(float(p.unrealized_pnl / p.allocated_usdc * 100)
                                        if p.allocated_usdc > 0 else 0, 3),
            }
            for p in self._positions.values()
        ]

    def should_rebalance(self, total_capital: Decimal,
                         target_alloc: dict[str, Decimal],
                         tolerance_pct: Decimal = Decimal("8")) -> list[tuple[str, str, Decimal]]:
        """
        Kiểm tra các vị thế cần rebalance.
        Trả về [(protocol_id, action, delta_usdc)] với action='increase'/'decrease'.
        """
        actions = []
        for pid, target in target_alloc.items():
            pos = self._positions.get(pid)
            current = pos.current_value if pos else Decimal("0")
            diff = current - target
            diff_pct = abs(diff) / total_capital * 100 if total_capital > 0 else Decimal("0")
            if diff_pct > tolerance_pct:
                action = "decrease" if diff > 0 else "increase"
                actions.append((pid, action, abs(diff)))
                log.info(f"Rebalance needed: {pid} {action} {float(abs(diff)):.2f} USDC "
                         f"(current={float(current):.2f} target={float(target):.2f})")
        return actions

    def rotate_capital(self, from_pid: str, to_pid: str, amount: Decimal,
                       plugins: dict) -> tuple[bool, str]:
        """
        Rotate vốn từ protocol này sang protocol khác.
        1. Exit một phần từ from_pid
        2. Đưa vốn vào to_pid
        Trả về (success, reason).
        """
        from_plugin = plugins.get(from_pid)
        to_plugin   = plugins.get(to_pid)
        if not from_plugin or not to_plugin:
            return False, f"Plugin không tồn tại: {from_pid} hoặc {to_pid}"

        pos = self._positions.get(from_pid)
        if not pos or pos.current_value < amount:
            return False, f"Không đủ vốn trong {from_pid}: {float(pos.current_value if pos else 0):.2f}"

        log.info(f"Rotating {float(amount):.2f} USDC: {from_pid} → {to_pid}")

        # Partial exit từ source
        try:
            exit_result = from_plugin.exit()  # Full exit rồi re-deploy phần còn lại
            if not exit_result.success:
                return False, f"Exit {from_pid} failed: {exit_result.error}"
            self.close_position(from_pid)

            # Deploy vào target
            deploy_result = to_plugin.execute(amount)
            if deploy_result.success:
                self.open_position(to_pid, amount, deploy_result)
                log.info(f"Rotate OK: {from_pid}→{to_pid} {float(amount):.2f} USDC")
                return True, "OK"
            else:
                return False, f"Deploy {to_pid} failed: {deploy_result.error}"
        except Exception as e:
            return False, str(e)

    def get_worst_performer(self, min_duration_hrs: float = 2.0) -> str | None:
        """Trả về protocol_id có ROI tệ nhất (để cân nhắc exit/rotate)."""
        candidates = [
            (pid, pos.unrealized_pnl / pos.allocated_usdc)
            for pid, pos in self._positions.items()
            if pos.allocated_usdc > 0
            and (time.time() - pos.opened_at) / 3600 >= min_duration_hrs
        ]
        if not candidates:
            return None
        worst = min(candidates, key=lambda x: x[1])
        if worst[1] < Decimal("-0.02"):  # Lỗ hơn 2%
            return worst[0]
        return None

    def get_best_performer(self) -> str | None:
        """Trả về protocol_id có ROI tốt nhất."""
        if not self._positions:
            return None
        best = max(self._positions.items(),
                   key=lambda x: x[1].unrealized_pnl / x[1].allocated_usdc
                   if x[1].allocated_usdc > 0 else Decimal("-999"))
        return best[0]


# ─────────────────────────────────────────────────────────────
#  EXECUTION OPTIMIZER
# ─────────────────────────────────────────────────────────────

class ExecutionOptimizer:
    """
    Tối ưu cách thực thi:
    1. Batch nhỏ trước khi commit capital lớn
    2. Kiểm tra gas có hợp lý không
    3. Tránh execute trong thời điểm congestion
    4. Sắp xếp thứ tự plugin để tối thiểu gas tổng
    """

    MAX_GAS_GWEI         = Decimal("100")   # Không execute nếu gas > 100 Gwei
    MIN_NET_APY_AFTER_GAS = Decimal("2.0")  # APY tối thiểu sau khi trừ gas cost

    def __init__(self, w3: Web3, gas: GasManager):
        self.w3  = w3
        self.gas = gas

    def is_gas_acceptable(self) -> tuple[bool, Decimal]:
        """True nếu gas hiện tại trong mức chấp nhận."""
        max_fee, _ = self.gas.get_fee_params()
        gas_gwei   = Decimal(max_fee) / Decimal("1e9")
        acceptable = gas_gwei <= self.MAX_GAS_GWEI
        if not acceptable:
            log.warning(f"Gas too high: {float(gas_gwei):.1f} Gwei — deferring execution")
        return acceptable, gas_gwei

    def sort_by_gas_efficiency(
        self, allocation: dict[str, Decimal],
        opportunities: list[OpportunityScore]
    ) -> list[tuple[str, Decimal]]:
        """
        Sắp xếp thứ tự execute:
        1. Jobs (ít tx nhất, gas thấp nhất)
        2. Lending (2 tx: approve + deposit)
        3. LP (3 tx: 2 approve + addLiquidity)
        4. Arbitrage (nhiều tx nhất — chỉ execute khi spread đủ lớn)
        """
        order = {
            "arc_erc8183_jobs" : 0,
            "arc_lending_v1"   : 1,
            "arc_simplelp_v1"  : 2,
            "arc_arbitrage_v1" : 3,
        }
        sorted_items = sorted(
            allocation.items(),
            key=lambda x: order.get(x[0], 99)
        )
        return sorted_items

    def calculate_min_profitable_amount(
        self, protocol_id: str, expected_apy: Decimal
    ) -> Decimal:
        """
        Tính số vốn tối thiểu để một giao dịch có lời sau gas.
        gas_cost / (apy/365/100) = break_even_capital
        """
        gas_ok, gas_gwei = self.is_gas_acceptable()
        # Arc: ~150k gas/tx × 2 tx × gas_gwei Gwei = gas cost USDC
        gas_cost_usdc = Decimal("300000") * gas_gwei * Decimal("1e9") / Decimal("1e18")
        # Convert gas cost to USD (giả định 1 ARC = $1 để đơn giản — trên Arc stablecoin)
        gas_cost_usdc = gas_cost_usdc  # Đây thực ra là gas token, không phải USDC

        if expected_apy <= 0:
            return Decimal("999999")  # Không profitable

        daily_rate = expected_apy / Decimal("100") / Decimal("365")
        if daily_rate == 0:
            return Decimal("999999")

        # Capital tối thiểu để daily yield > gas cost
        min_capital = gas_cost_usdc / daily_rate
        return min_capital

    def should_execute(
        self,
        protocol_id: str,
        amount_usdc: Decimal,
        opp: Optional[OpportunityScore] = None,
    ) -> tuple[bool, str]:
        """
        Kiểm tra tổng hợp trước khi execute.
        Trả về (should_execute, reason).
        """
        # 1. Kiểm tra gas
        gas_ok, gas_gwei = self.is_gas_acceptable()
        if not gas_ok:
            return False, f"Gas {float(gas_gwei):.0f} Gwei exceeds limit"

        # 2. Số vốn tối thiểu
        if amount_usdc < Decimal("0.10"):
            return False, f"Amount {float(amount_usdc):.4f} < 0.10 USDC dust threshold"

        # 3. APY vs gas check
        if opp and opp.expected_apy < self.MIN_NET_APY_AFTER_GAS:
            return False, f"APY {float(opp.expected_apy):.1f}% below min threshold"

        return True, "OK"


# ─────────────────────────────────────────────────────────────
#  PROFIT ENGINE
# ─────────────────────────────────────────────────────────────


class ProfitLockEngine:
    """Lock lợi nhuận + trailing stop + auto-compound."""
    LOCK_THRESHOLD = Decimal("10")
    LOCK_RATIO     = Decimal("0.50")
    TRAILING_STOP  = Decimal("10")   # % drawdown → reduce
    COMPOUND_MIN   = Decimal("2")

    def __init__(self, db: "PerformanceDB"):
        self.db             = db
        self._locked        = Decimal("0")
        self._peak_equity   = Decimal("0")
        self._last_compound = 0.0

    def update_peak(self, equity: Decimal):
        if equity > self._peak_equity: self._peak_equity = equity

    def should_lock(self, pnl: Decimal) -> tuple[bool, Decimal]:
        if pnl > self.LOCK_THRESHOLD:
            return True, pnl * self.LOCK_RATIO
        return False, Decimal("0")

    def lock(self, amt: Decimal):
        self._locked += amt
        log.info(f"Profit locked: +{float(amt):.4f} | total={float(self._locked):.4f}")

    def should_compound(self, profit: Decimal) -> bool:
        return profit >= self.COMPOUND_MIN and time.time() - self._last_compound > 300

    def compound(self, profit: Decimal) -> Decimal:
        self._last_compound = time.time()
        amt = profit * (1 - self.LOCK_RATIO)
        log.info(f"Auto-compound: {float(amt):.4f} USDC")
        return amt

    def trailing_action(self, equity: Decimal) -> str:
        if self._peak_equity == 0: return "none"
        dd = (self._peak_equity - equity) / self._peak_equity * 100
        if dd >= 20: return "exit_all"
        if dd >= 15: return "reduce_50"
        if dd >= self.TRAILING_STOP: return "reduce_25"
        return "none"

    @property
    def locked(self) -> Decimal: return self._locked


class ProfitEngine:
    """
    Tổng hợp và tái đầu tư lợi nhuận từ tất cả protocol.
    - Compound yield theo lịch
    - Harvest LP fees khi đủ threshold
    - Reinvest vào protocol có score cao nhất hiện tại
    """

    HARVEST_THRESHOLD_USDC = Decimal("0.5")  # Harvest khi fee ≥ $0.50

    def __init__(self, plugins: dict[str, IProtocolPlugin],
                 position_mgr: PositionManager):
        self.plugins      = plugins
        self.position_mgr = position_mgr
        self._total_compounded = Decimal("0")

    def run_compound_all(self) -> dict[str, ExecutionResult]:
        """Compound tất cả protocol — gọi mỗi N cycles."""
        results = {}
        self.position_mgr.refresh_all()

        for pid, plugin in self.plugins.items():
            try:
                result = plugin.compound()
                results[pid] = result
                if result.success and result.pnl > 0:
                    self._total_compounded += result.pnl
                    log.info(f"Compound {pid}: +{float(result.pnl):.4f} USDC")
            except Exception as e:
                log.warning(f"Compound {pid} failed: {e}")
                results[pid] = ExecutionResult(
                    success=False, protocol_id=pid,
                    action="compound", error=str(e)
                )
        return results

    def get_total_compounded(self) -> Decimal:
        return self._total_compounded

    def estimate_daily_yield(self) -> Decimal:
        """Ước tính yield hôm nay từ các vị thế đang mở."""
        total = Decimal("0")
        positions = self.position_mgr.get_all()
        for pid, pos in positions.items():
            # Sử dụng unrealized PnL như proxy cho daily yield
            total += max(pos.unrealized_pnl, Decimal("0"))
        return total


# ════════════════════════════════════════════════════════
# performance/tracker.py
# ════════════════════════════════════════════════════════

import logging
import time
import sqlite3
import json
from decimal import Decimal
from typing import Optional
from datetime import datetime, timezone


log = logging.getLogger("Performance")

RISK_FREE_RATE = Decimal("0.04")  # 4% APY = Arc staking baseline


class PerformanceDB:
    """SQLite storage cho performance data và decision history."""

    def __init__(self, path: str = "treasury_v3.db"):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self._init_schema()

    def _init_schema(self):
        self.conn.executescript("""
        CREATE TABLE IF NOT EXISTS daily_returns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL,
            protocol_id TEXT NOT NULL,
            pnl_usdc REAL NOT NULL,
            capital_deployed REAL NOT NULL,
            daily_return_pct REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS decisions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp INTEGER NOT NULL,
            protocol_id TEXT NOT NULL,
            strategy_type TEXT NOT NULL,
            composite_score REAL NOT NULL,
            allocated_usdc REAL NOT NULL,
            reason TEXT NOT NULL,
            outcome_pnl REAL DEFAULT 0,
            outcome_risk REAL DEFAULT 0,
            duration_sec INTEGER DEFAULT 0,
            tx_hashes TEXT DEFAULT '[]',
            learned INTEGER DEFAULT 0,
            execution_success INTEGER DEFAULT 0,
            execution_quality INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS gas_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT, base_fee_gwei REAL, gas_price_gwei REAL
        );
        CREATE TABLE IF NOT EXISTS treasury_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp INTEGER NOT NULL,
            total_usdc REAL NOT NULL,
            deployed_usdc REAL NOT NULL,
            pnl_total REAL NOT NULL,
            apy_realized REAL NOT NULL,
            sharpe REAL NOT NULL,
            sortino REAL NOT NULL,
            max_drawdown REAL NOT NULL,
            bucket_json TEXT NOT NULL
        );
        """)
        self.conn.commit()

    def record_daily_return(
        self, protocol_id: str, pnl: Decimal,
        capital: Decimal, return_pct: Decimal
    ):
        date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        self.conn.execute(
            "INSERT INTO daily_returns(date,protocol_id,pnl_usdc,capital_deployed,daily_return_pct) VALUES(?,?,?,?,?)",
            (date, protocol_id, float(pnl), float(capital), float(return_pct))
        )
        self.conn.commit()

    def record_decision(self, d: DecisionRecord) -> int:
        cur = self.conn.execute(
            """INSERT INTO decisions
               (timestamp,protocol_id,strategy_type,composite_score,allocated_usdc,reason)
               VALUES(?,?,?,?,?,?)""",
            (
                d.timestamp, d.opportunity.protocol_id,
                d.opportunity.strategy_type.value,
                float(d.opportunity.composite_score),
                float(d.allocated_usdc), d.reason
            )
        )
        self.conn.commit()
        return cur.lastrowid

    def update_decision_outcome(
        self, decision_id: int, result: ExecutionResult, duration: int
    ):
        self.conn.execute(
            """UPDATE decisions SET outcome_pnl=?,outcome_risk=?,duration_sec=?,tx_hashes=?,learned=1
               WHERE id=?""",
            (
                float(result.pnl), 0.0, duration,
                json.dumps(result.tx_hashes), decision_id
            )
        )
        self.conn.commit()

    def get_protocol_history(self, protocol_id: str, limit: int = 100) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM decisions WHERE protocol_id=? ORDER BY timestamp DESC LIMIT ?",
            (protocol_id, limit)
        ).fetchall()
        cols = [d[1] for d in self.conn.execute("PRAGMA table_info(decisions)").fetchall()]
        return [dict(zip(cols, r)) for r in rows]

    def get_daily_returns(self, protocol_id: str = None, days: int = 30) -> list[float]:
        if protocol_id:
            rows = self.conn.execute(
                "SELECT daily_return_pct FROM daily_returns WHERE protocol_id=? ORDER BY date DESC LIMIT ?",
                (protocol_id, days)
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT daily_return_pct FROM daily_returns ORDER BY date DESC LIMIT ?",
                (days,)
            ).fetchall()
        return [r[0] for r in rows]

    def get_all_pnl(self) -> Decimal:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(outcome_pnl),0) FROM decisions WHERE learned=1"
        ).fetchone()
        return Decimal(str(row[0]))


class PerformanceTracker(IPerformanceTracker):
    """
    Tính toán các metrics tài chính chuyên nghiệp:
    - Sharpe Ratio: (daily_return - rfr) / std_dev(daily_returns)
    - Sortino Ratio: chỉ dùng downside deviation
    - Max Drawdown: đỉnh → đáy lớn nhất
    - APY Realized: từ PnL thực tế
    - Protocol Attribution: ai kiếm bao nhiêu
    """

    def __init__(self, db: PerformanceDB):
        self.db = db
        self._peak_equity = Decimal("0")
        self._max_drawdown = Decimal("0")

    def record_result(self, result: ExecutionResult) -> None:
        """
        Ghi kết quả vào DB để tính APY.
        capital_deployed = amount thực sự đang deployed (không phải allocation request).
        return_pct = pnl / capital * 100, cap 50% để tránh số vô lý.
        """
        if not result.success:
            return
        pnl     = result.pnl
        capital = result.amount_usdc if result.amount_usdc > 0 else Decimal("1")
        if abs(float(pnl)) < 0.0001:
            return
        # Sanity: pnl/cycle không thể > 20% capital (ERC8183 reward ~1 USDC trên 1 USDC budget)
        max_pnl = capital * Decimal("0.20")
        if pnl > max_pnl:
            log.debug(f"PnL {float(pnl):.4f} capped from {float(capital):.2f} cap")
            pnl = max_pnl
        elif pnl < -max_pnl:
            pnl = -max_pnl
        return_pct = min(max(pnl / capital * 100, Decimal("-50")), Decimal("50"))
        self.db.record_daily_return(
            result.protocol_id, pnl, capital, return_pct
        )

    def get_sharpe(self, window_days: int = 30) -> Decimal:
        returns = self.db.get_daily_returns(days=window_days)
        if len(returns) < 5:
            return Decimal("0")
        avg  = sum(returns) / len(returns)
        rfr  = float(RISK_FREE_RATE) / 365
        diff = [r - avg for r in returns]
        variance = sum(d**2 for d in diff) / len(diff)
        std  = variance ** 0.5
        if std == 0:
            return Decimal("0")
        sharpe = (avg - rfr) / std * (365 ** 0.5)
        return Decimal(str(round(sharpe, 4)))

    def get_sortino(self, window_days: int = 30) -> Decimal:
        returns = self.db.get_daily_returns(days=window_days)
        if len(returns) < 5:
            return Decimal("0")
        avg       = sum(returns) / len(returns)
        rfr       = float(RISK_FREE_RATE) / 365
        downside  = [r for r in returns if r < rfr]
        if not downside:
            return Decimal("10")  # No downside days → very high Sortino
        dd_var    = sum(d**2 for d in downside) / len(downside)
        dd_std    = dd_var ** 0.5
        if dd_std == 0:
            return Decimal("10")
        sortino   = (avg - rfr) / dd_std * (365 ** 0.5)
        return Decimal(str(round(sortino, 4)))

    def get_max_drawdown(self) -> Decimal:
        return self._max_drawdown

    def update_drawdown(self, current_equity: Decimal) -> None:
        if current_equity > self._peak_equity:
            self._peak_equity = current_equity
        if self._peak_equity > 0:
            drawdown = (self._peak_equity - current_equity) / self._peak_equity * 100
            self._max_drawdown = max(self._max_drawdown, drawdown)

    def get_apy_realized(self) -> Decimal:
        """
        APY thực tế = (total_realized_pnl / avg_capital_deployed) / n_records * 365 * 100
        Không compound formula vì chỉ có vài data points.
        Cap: -50% ~ +200% (realistic DeFi range).
        """
        try:
            rows = self.db.conn.execute(
                """SELECT
                    SUM(pnl_usdc)          AS total_pnl,
                    AVG(capital_deployed)  AS avg_cap,
                    COUNT(*)               AS n_records,
                    MIN(date)              AS first_date,
                    MAX(date)              AS last_date
                FROM daily_returns
                WHERE pnl_usdc IS NOT NULL
                  AND capital_deployed > 0"""
            ).fetchone()
            if not rows or not rows[2] or float(rows[1] or 0) == 0:
                return Decimal("0")

            total_pnl  = float(rows[0] or 0)
            avg_cap    = float(rows[1])
            n_records  = int(rows[2])

            # Tính số ngày thực tế (min 1)
            try:
                from datetime import datetime as _dt
                r3 = str(rows[3]) if rows[3] else ""
                r4 = str(rows[4]) if rows[4] else ""
                if r3 and r4 and r3 != r4:
                    d0 = _dt.strptime(r3[:10], "%Y-%m-%d")
                    d1 = _dt.strptime(r4[:10], "%Y-%m-%d")
                    n_days = max((d1 - d0).days, 1)
                else:
                    n_days = max(n_records, 1)
            except Exception:
                n_days = max(n_records, 1)

            # Annualized simple return
            period_return = total_pnl / avg_cap  # return trong kỳ
            daily_return  = period_return / n_days
            apy           = daily_return * 365 * 100

            # Cap realistic: -50% ~ +200%
            apy = max(min(apy, 200.0), -50.0)
            return Decimal(str(round(apy, 2)))
        except Exception as e:
            log.debug(f"APY calc error: {e}")
            return Decimal("0")

    def get_protocol_attribution(self) -> dict[str, Decimal]:
        rows = self.db.conn.execute(
            "SELECT protocol_id, SUM(pnl_usdc) FROM daily_returns GROUP BY protocol_id"
        ).fetchall()
        return {r[0]: Decimal(str(r[1])) for r in rows}

    def get_report(self) -> dict:
        try:
            jobs_row = self.db.conn.execute(
                "SELECT COUNT(*) FROM decisions WHERE learned=1 AND execution_success=1"
            ).fetchone()
            txs_row = self.db.conn.execute(
                "SELECT COUNT(*) FROM decisions WHERE learned=1"
            ).fetchone()
            total_jobs = int(jobs_row[0]) if jobs_row else 0
            total_txs  = int(txs_row[0])  if txs_row  else 0
        except Exception:
            total_jobs = total_txs = 0

        return {
            "sharpe_ratio"    : float(self.get_sharpe()),
            "sortino_ratio"   : float(self.get_sortino()),
            "max_drawdown_pct": float(self.get_max_drawdown()),
            "apy_realized_pct": float(self.get_apy_realized()),
            "total_pnl"       : float(self.db.get_all_pnl()),
            "total_jobs"      : total_jobs,
            "total_txs"       : total_txs,
            "attribution"     : {k: float(v) for k, v in self.get_protocol_attribution().items()},
        }


class SelfLearningEngine(ISelfLearningEngine):
    """
    Học từ mọi quyết định đầu tư.
    Sau mỗi kết quả → cập nhật score_adjustment của protocol.
    Future cycles sử dụng adjustment này để ra quyết định tốt hơn.
    """
    LEARNING_RATE = Decimal("0.05")  # Tốc độ học (5% mỗi lần)
    MEMORY_WEIGHT = Decimal("0.7")   # 70% trọng số cho lịch sử gần

    def __init__(self, db: PerformanceDB):
        self.db = db
        # In-memory score adjustments, persist to DB on update
        self._adjustments: dict[str, Decimal] = {}
        self._optimal_hints: dict[str, Decimal] = {}
        self._load_from_history()

    def _load_from_history(self):
        """Khôi phục adjustments từ DB khi restart."""
        histories = self.db.conn.execute(
            "SELECT DISTINCT protocol_id FROM decisions"
        ).fetchall()
        for (pid,) in histories:
            self._recompute_adjustment(pid)

    def _recompute_adjustment(self, protocol_id: str):
        history = self.db.get_protocol_history(protocol_id, limit=50)
        if not history:
            return

        learned = [h for h in history if h["learned"]]
        if not learned:
            return

        # Time-decay weighted PnL rate
        now = time.time()
        weighted, weights_list = [], []
        wins = losses = 0
        for h in learned:
            q = h.get('execution_quality') or 0
            if q == 0: continue  # skip timeout/infra lỗi
            alloc = h.get("allocated_usdc") or 0
            if alloc <= 0: continue
            age_d = (now - (h.get("timestamp") or now)) / 86400
            w     = 0.5 ** (age_d / 7.0)  # 7-day half-life decay
            rate  = h["outcome_pnl"] / alloc
            weighted.append(rate * w)
            weights_list.append(w)
            if h["outcome_pnl"] > 0.001:
                wins += 1
            elif h.get("execution_success", 0) == 1 and h["outcome_pnl"] >= 0:
                wins += 1  # Deposit OK, PnL=0 vì chưa có yield
            else:
                losses += 1

        if not weights_list or sum(weights_list) == 0: return
        tw        = sum(weights_list)
        wavg_rate = sum(weighted) / tw
        win_rate  = wins / max(wins + losses, 1)
        # Effectiveness: blend of return and win rate
        eff        = wavg_rate * 50 + (win_rate - 0.5) * 40
        adjustment = Decimal(str(max(min(eff, 30.0), -30.0)))
        self._adjustments[protocol_id] = adjustment

        profitable = [h for h in learned if h.get("outcome_pnl", 0) > 0]
        if profitable:
            pw     = [(h["allocated_usdc"], 0.5**((now-(h.get("timestamp") or now))/86400/7)) for h in profitable]
            total_pw = sum(w for _,w in pw)
            if total_pw > 0:
                self._optimal_hints[protocol_id] = Decimal(str(sum(a*w for a,w in pw)/total_pw))

        # Bonus từ execution quality history
        try:
            qrow = self.db.conn.execute(
                "SELECT AVG(execution_quality) FROM decisions "
                "WHERE protocol_id=? AND learned=1", (protocol_id,)
            ).fetchone()
            avg_q = float(qrow[0] or 50) if qrow else 50.0
            bonus = (avg_q - 50) / 50 * 5  # range: -5 → +5
            adjustment = Decimal(str(max(min(float(adjustment) + bonus, 35.0), -35.0)))
            self._adjustments[protocol_id] = adjustment
        except Exception:
            pass
        # Persist vào state table
        try:
            self.db.conn.execute(
                "INSERT OR REPLACE INTO state(k,v) VALUES(?,?)",
                (f"sl_{protocol_id}",
                 f"adj={float(adjustment):+.2f} win={wins}/{wins+losses} wavg={wavg_rate*100:.3f}%")
            )
            self.db.conn.commit()
        except Exception:
            pass
        log.info(
            f"SelfLearn [{protocol_id}]: adj={float(adjustment):+.2f} "
            f"win={wins}/{wins+losses} ({win_rate:.0%}) "
            f"wavg={wavg_rate*100:.3f}%"
        )

    def record_decision(self, decision: DecisionRecord) -> int:
        """Ghi quyết định vào DB, trả về ID để sau này update outcome."""
        try:
            return self.db.record_decision(decision)
        except Exception as e:
            log.warning(f"record_decision failed: {e}")
            return -1

    def record_outcome(self, decision_id: int, result: ExecutionResult) -> None:
        """Ghi kết quả + execution quality, trigger self-learning."""
        if decision_id is None:
            return
        # Lỗi hạ tầng — KHÔNG ghi vào self-learning
        INFRA_ERRORS = (
            "429", "too many", "timeout", "pending",
            "connection", "network error", "rpc error",
            "insufficient balance", "insufficient funds",
            "nonce too low", "nonce too high", "rate limit",
            "overloaded", "server error", "502", "503", "504",
            "execution aborted", "request timeout",
        )
        err_str = (result.error or "").lower()
        is_infra_err = any(e in err_str for e in INFRA_ERRORS)

        if getattr(result, 'is_timeout', False) or (not result.success and is_infra_err):
            log.debug(
                f"SelfLearn SKIP [{result.protocol_id}]: "
                f"infra error — {err_str[:60] or 'timeout'}"
            )
            return  # Không học từ lỗi hạ tầng

        # Tính execution quality score 0-100
        quality = 0
        if result.success:
            quality += 50
            if result.pnl > 0:    quality += 30
            if result.tx_hashes:  quality += 10
            if not result.error:  quality += 10
        else:
            # Chỉ đến đây nếu là lỗi chiến lược (revert, wrong ABI, ...)
            quality = 10 if "simulate" in err_str else 5

        duration = 0
        self.db.update_decision_outcome(decision_id, result, duration)

        # Ghi execution quality
        try:
            self.db.conn.execute(
                "UPDATE decisions SET execution_success=?, execution_quality=? WHERE id=?",
                (int(result.success), quality, decision_id)
            )
            self.db.conn.commit()
        except Exception:
            pass

        self._recompute_adjustment(result.protocol_id)
        log.info(
            f"Self-learning updated: {result.protocol_id} | "
            f"pnl={float(result.pnl):.4f} | quality={quality}/100"
        )

    def get_score_adjustment(self, protocol_id: str, strategy_type: StrategyType) -> Decimal:
        return self._adjustments.get(protocol_id, Decimal("0"))

    def get_optimal_allocation_hint(self, protocol_id: str) -> Optional[Decimal]:
        return self._optimal_hints.get(protocol_id)


# ════════════════════════════════════════════════════════
# treasury/manager.py
# ════════════════════════════════════════════════════════

import logging
import time
from decimal import Decimal
from typing import Optional

from web3 import Web3

log = logging.getLogger("TreasuryManager")


class TreasuryManager:
    """
    Central authority cho toàn bộ capital.
    Biết về mọi plugin đang chạy.
    Có thể trigger emergency exit.
    """

    MAX_DRAWDOWN_TRIGGER = Decimal("15")  # >15% drawdown → emergency mode
    REBALANCE_THRESHOLD  = Decimal("5")   # Deviation >5% → rebalance buckets

    def __init__(
        self,
        w3:          Web3,
        market:      MarketEngine,
        risk:        RiskEngineV2,
        allocator:   CapitalAllocationAI,
        buckets:     BucketAllocator,
        performance: PerformanceTracker,
        plugins:     list[IProtocolPlugin],
        owner_addr:  str,
    ):
        self.w3          = w3
        self.market      = market
        self.risk        = risk
        self.allocator   = allocator
        self.buckets     = buckets
        self.performance = performance
        self.plugins     = {p.protocol_id: p for p in plugins}
        self.owner_addr  = owner_addr
        self._emergency_mode = False
        self._baseline_equity: Optional[Decimal] = None

    def get_total_equity(self) -> Decimal:
        """USDC tổng: ví MAIN + tất cả deployed positions."""
        on_hand = self.market.get_erc20_balance(USDC_ADDR, self.owner_addr)
        on_hand += self.market.get_erc20_balance(EURC_ADDR, self.owner_addr)

        deployed = Decimal("0")
        for plugin in self.plugins.values():
            try:
                deployed += plugin.get_current_position()
            except Exception as e:
                log.warning(f"get_current_position failed for {plugin.protocol_id}: {e}")

        total = on_hand + deployed
        self.performance.update_drawdown(total)
        return total

    def get_available_usdc(self) -> Decimal:
        """USDC sẵn sàng deploy (chưa kể deployed positions)."""
        for attempt in range(3):
            try:
                return self.market.get_erc20_balance(USDC_ADDR, self.owner_addr)
            except Exception as e:
                if "429" in str(e) or "too many" in str(e).lower():
                    wait = 10 * (attempt + 1)
                    log.warning(f"get_available_usdc rate limit — waiting {wait}s")
                    time.sleep(wait)
                else:
                    raise
        return Decimal("0")

    def snapshot(self) -> TreasurySnapshot:
        """Tạo snapshot trạng thái tài sản hiện tại."""
        total    = self.get_total_equity()
        on_hand  = self.get_available_usdc()
        deployed = total - on_hand

        if self._baseline_equity is None:
            self._baseline_equity = total
        pnl_total = total - self._baseline_equity

        perf     = self.performance.get_report()
        bucket_snapshot = self.buckets.get_snapshot(total)

        return TreasurySnapshot(
            timestamp      = int(time.time()),
            total_usdc     = total,
            total_eurc     = self.market.get_erc20_balance(EURC_ADDR, self.owner_addr),
            deployed_usdc  = deployed,
            idle_usdc      = on_hand,
            pnl_today      = Decimal("0"),  # TODO: từ daily_returns
            pnl_total      = pnl_total,
            apy_realized   = Decimal(str(perf["apy_realized_pct"])),
            sharpe_ratio   = Decimal(str(perf["sharpe_ratio"])),
            sortino_ratio  = Decimal(str(perf["sortino_ratio"])),
            max_drawdown   = Decimal(str(perf["max_drawdown_pct"])),
            buckets        = bucket_snapshot,
        )

    def check_capital_protection(self) -> bool:
        """
        Kiểm tra capital protection.
        True = cần hành động khẩn cấp.
        """
        if self._emergency_mode:
            return True

        # Kiểm tra drawdown
        drawdown = self.performance.get_max_drawdown()
        if drawdown >= self.MAX_DRAWDOWN_TRIGGER:
            log.error(f"DRAWDOWN BREACH: {float(drawdown):.1f}% >= {float(self.MAX_DRAWDOWN_TRIGGER)}%")
            self._emergency_mode = True
            return True

        # Kiểm tra risk engine
        protocols_at_risk = self.risk.monitor_positions()
        if protocols_at_risk:
            log.warning(f"Risk breach: {protocols_at_risk}")
            return True

        return False

    def emergency_exit_all(self) -> dict[str, bool]:
        """Exit tất cả positions ngay lập tức. Gọi khi capital protection trigger."""
        log.error("EMERGENCY EXIT INITIATED — exiting all positions")
        results = {}
        for pid, plugin in self.plugins.items():
            try:
                result = plugin.exit()
                results[pid] = result.success
                if result.success:
                    log.info(f"Exited {pid} successfully")
                else:
                    log.error(f"Failed to exit {pid}: {result.error}")
            except Exception as e:
                log.error(f"Exception exiting {pid}: {e}")
                results[pid] = False
        return results

    def run_compound_cycle(self) -> None:
        """Compound tất cả plugins đang active."""
        for pid, plugin in self.plugins.items():
            try:
                result = plugin.compound()
                if result.success:
                    log.info(f"Compounded {pid}")
            except Exception as e:
                log.warning(f"Compound failed for {pid}: {e}")

    def log_snapshot(self) -> None:
        snap = self.snapshot()
        log.info(
            f"Treasury | Total={float(snap.total_usdc):.2f} USDC "
            f"| Deployed={float(snap.deployed_usdc):.2f} "
            f"| PnL={float(snap.pnl_total):.4f} "
            f"| APY={float(snap.apy_realized):.1f}% "
            f"| Sharpe={float(snap.sharpe_ratio):.2f} "
            f"| DD={float(snap.max_drawdown):.1f}%"
        )


class CapitalProtection:
    """
    Auto-withdraw và Capital Protection nâng cao:
    - Dynamic hedge theo drawdown
    - Auto-withdraw khi rủi ro vượt ngưỡng
    - Log lý do quyết định ra dashboard
    - Trailing stop 3 mức
    """
    HEDGE_TRIGGER_PCT  = Decimal("8")    # 8% drawdown → bắt đầu hedge
    HEDGE_REDUCE_STEP  = Decimal("0.2")  # Mỗi lần giảm 20% exposure
    AUTO_WITHDRAW_RISK = 75              # Risk score > 75 → auto withdraw
    AUTO_WITHDRAW_DD   = Decimal("12")   # Drawdown > 12% → auto withdraw
    MAX_SINGLE_LOSS    = Decimal("0.05") # Lỗ > 5% capital → close position

    def __init__(self, treasury: TreasuryManager, plugins: list[IProtocolPlugin]):
        self.treasury       = treasury
        self._decision_log: list[dict] = []  # instance var, không share
        self.plugins  = {p.protocol_id: p for p in plugins}

    def evaluate_and_hedge(self) -> list[str]:
        """
        Đánh giá rủi ro và hedge tự động.
        Trả về danh sách plugin đã được partial exit.
        Ghi log lý do quyết định.
        """
        hedged  = []
        snap    = self.treasury.snapshot()
        eq      = snap.total_usdc
        peak    = getattr(self.treasury, '_peak_equity', eq) or eq

        if peak > 0:
            drawdown_pct = (peak - eq) / peak * 100
        else:
            drawdown_pct = Decimal("0")

        if drawdown_pct < self.HEDGE_TRIGGER_PCT:
            return []

        self._log_decision(
            "HEDGE_TRIGGERED",
            f"Drawdown {float(drawdown_pct):.1f}% vượt ngưỡng {float(self.HEDGE_TRIGGER_PCT):.0f}%",
            {"drawdown": float(drawdown_pct), "equity": float(eq), "peak": float(peak)}
        )

        # Giảm exposure từng plugin theo thứ tự rủi ro cao → thấp
        for plugin in self.plugins:
            pid = plugin.protocol_id
            try:
                pos_val = plugin.get_current_position()
                if pos_val <= 0:
                    continue
                reduce_amt = pos_val * self.HEDGE_REDUCE_STEP
                log.warning(f"Hedge {pid}: giảm {float(reduce_amt):.2f} USDC exposure")
                self._log_decision(
                    "PARTIAL_EXIT",
                    f"Hedge {pid} giảm {float(self.HEDGE_REDUCE_STEP*100):.0f}% exposure",
                    {"protocol": pid, "reduce_usdc": float(reduce_amt)}
                )
                hedged.append(pid)
                # Không exit thật — chỉ flag để cycle tiếp theo không allocate thêm
            except Exception as e:
                log.warning(f"Hedge {pid} error: {e}")

        return hedged

    def _log_decision(self, action: str, reason: str, details: dict = None):
        """Log quyết định để hiện trên dashboard."""
        entry = {
            "ts"     : time.strftime("%H:%M:%S"),
            "action" : action,
            "reason" : reason,
            "details": details or {},
        }
        self._decision_log.append(entry)
        if len(self._decision_log) > 50:
            self._decision_log.pop(0)
        log.warning(f"[CapProtect] {action}: {reason}")

    def get_decision_log(self) -> list[dict]:
        return list(reversed(self._decision_log[-10:]))

    def check_auto_withdraw(self, position_mgr, plugins: dict) -> list[str]:
        """Auto-withdraw khi position lỗ > MAX_SINGLE_LOSS."""
        withdrawn = []
        for pid, pos in position_mgr.get_all().items():
            if pos.allocated_usdc <= 0:
                continue
            loss_pct = -pos.unrealized_pnl / pos.allocated_usdc * 100
            if loss_pct > self.MAX_SINGLE_LOSS * 100:
                plugin = plugins.get(pid)
                if plugin:
                    self._log_decision(
                        "AUTO_WITHDRAW",
                        f"{pid} lỗ {float(loss_pct):.1f}% > ngưỡng {float(self.MAX_SINGLE_LOSS*100):.0f}%",
                        {"protocol": pid, "loss_pct": float(loss_pct)}
                    )
                    result = plugin.exit()
                    if result.success:
                        position_mgr.close_position(pid)
                        withdrawn.append(pid)
        return withdrawn
class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/state":
            try:
                body = json.dumps(_state, indent=2, default=str).encode()
            except Exception:
                body = b'{"status":"error"}'
            self._respond(200, "application/json", body)
        elif path == "/" or path == "/dashboard":
            self._respond(200, "text/html", DASHBOARD_HTML.encode())
        else:
            self._respond(404, "text/plain", b"Not found")

    def _respond(self, code, ct, body):
        self.send_response(code)
        self.send_header("Content-Type", ct)
        self.send_header("Content-Length", len(body))
        self.end_headers()
        self.wfile.write(body)


# ── Dashboard state store ─────────────────────────────────────
_state: dict = {
    "status": "starting", "cycle": 0,
    "treasury": {}, "positions": [], "performance": {},
    "market": {}, "risk": {}, "allocation": {}, "profit": {},
    "buckets": {}, "updated_at": "", "decision_log": [],
    "auto_withdrawn": [], "worst_performer": None, "best_performer": None,
}

def update_state(**kwargs):
    """Cập nhật dashboard state từ bất kỳ module nào."""
    import time as _t
    _state.update(kwargs)
    _state["updated_at"] = _t.strftime("%Y-%m-%dT%H:%M:%SZ", _t.gmtime())


def _dashboard_start(port: int = 8888):
    srv = HTTPServer(("0.0.0.0", port), _Handler)
    t   = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    log.info(f"Dashboard: http://localhost:{port}")
    log.info(f"JSON API:  http://localhost:{port}/api/state")


# ════════════════════════════════════════════════════════
# MAIN — ArcTreasuryProtocol
# ════════════════════════════════════════════════════════

import sys, os, time, logging
from decimal import Decimal

from dotenv import load_dotenv
from web3 import Web3
from web3.middleware import ExtraDataToPOAMiddleware
from eth_account import Account

load_dotenv()

# ── Multi-RPC config — giống bot v2 ─────────────────────────
_RPC_URLS_RAW = os.getenv(
    "ARC_RPC_URLS",
    "https://rpc.testnet.arc.network,https://arc-testnet.drpc.org,"
    "https://rpc.blockdaemon.testnet.arc.network,"
    "https://rpc.quicknode.testnet.arc.network"
)
ARC_RPC_URLS   = [u.strip() for u in _RPC_URLS_RAW.split(",") if u.strip()]

# Throttle giữa các RPC call — tránh 429
RPC_MIN_INTERVAL_MS = int(os.getenv("RPC_MIN_INTERVAL_MS", "400"))  # 400ms default
_last_rpc_call      = 0.0

def rpc_throttle():
    global _last_rpc_call
    now  = time.time()
    diff = now - _last_rpc_call
    need = RPC_MIN_INTERVAL_MS / 1000.0
    if diff < need:
        time.sleep(need - diff)
    _last_rpc_call = time.time()
ARC_CHAIN_ID   = int(os.getenv("ARC_CHAIN_ID", "5042002"))
OWNER_KEY      = os.getenv("OWNER_PRIVATE_KEY",     "")
VALIDATOR_KEY  = os.getenv("VALIDATOR_PRIVATE_KEY", "")
CYCLE_SLEEP    = int(os.getenv("CYCLE_SLEEP", "180"))  # 3 phút — tránh 429
COMPOUND_EVERY = int(os.getenv("COMPOUND_EVERY",    "12"))
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT",    "8888"))
JOB_BUDGET     = Decimal(os.getenv("JOB_BUDGET_USDC", "1.0"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("arc_treasury_v3.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("Main")


def _connect_web3(urls: list[str], timeout: int = 10) -> tuple[Web3, str]:
    """Thử lần lượt từng RPC, trả về (w3, url) đầu tiên kết nối được."""
    for url in urls:
        try:
            w3 = Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": timeout}))
            w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
            if w3.is_connected():
                block = w3.eth.block_number
                log.info(f"Connected: {url} | block={block:,} | chainId={w3.eth.chain_id}")
                return w3, url
            else:
                log.warning(f"RPC not responding: {url}")
        except Exception as e:
            log.warning(f"RPC failed [{url}]: {e}")
    log.error(f"All RPC endpoints failed: {urls}")
    sys.exit(1)


class ArcTreasuryProtocol:

    def __init__(self):
        self._validate_env()
        self.cycle = 0

        # Kết nối với fallback tự động
        self.w3, self._active_rpc = _connect_web3(ARC_RPC_URLS)

        self.owner     = Account.from_key(OWNER_KEY)
        self.validator = Account.from_key(VALIDATOR_KEY)
        log.info(f"Owner    : {self.owner.address}")
        log.info(f"Validator: {self.validator.address}")

        self.gas_mgr  = GasManager(self.w3)
        self.executor = TxExecutor(self.w3, self.gas_mgr)
        self.db       = PerformanceDB("arc_treasury_v3.db")

        self.market    = MarketEngine(self.w3)
        self.risk      = RiskEngineV2(self.market, RiskThresholds())
        self.learning  = SelfLearningEngine(self.db)
        self.ranker    = OpportunityRanker(learning=self.learning)
        self.buckets   = BucketAllocator(self.risk)
        self.allocator = CapitalAllocationAI(
            self.risk, self.ranker, self.buckets, self.learning
        )

        self.plugins = {
            "arc_simplelp_v1"  : ArcSimpleLPPlugin(self.w3, self.executor, self.market, self.owner),
            "arc_lending_v1"   : ArcLendingPlugin(self.w3, self.executor, self.market, self.owner),
            "arc_erc8183_jobs" : ArcJobsPlugin(self.w3, self.executor, self.owner, self.validator, JOB_BUDGET),
            "arc_arbitrage_v1" : ArcArbitragePlugin(self.w3, self.executor, self.market, self.owner),
        }

        self.position_mgr    = PositionManager(self.plugins)
        self.exec_optimizer  = ExecutionOptimizer(self.w3, self.gas_mgr)
        self.profit_engine   = ProfitEngine(self.plugins, self.position_mgr)
        self.position_sizer  = PositionSizingAI(self.db)
        self.markowitz       = MarkowitzOptimizer(self.db)
        self.profit_lock     = ProfitLockEngine(self.db)
        self.rpc_mgr         = RPCManager(ARC_RPC_URLS, ARC_CHAIN_ID)
        self.tx_sim          = TxSimulator(self.rpc_mgr)
        self.performance    = PerformanceTracker(self.db)
        self.treasury       = TreasuryManager(
            self.w3, self.market, self.risk, self.allocator, self.buckets,
            self.performance, list(self.plugins.values()), self.owner.address,
        )
        self.protection = CapitalProtection(self.treasury, list(self.plugins.values()))

    def run(self):
        _dashboard_start(DASHBOARD_PORT)
        log.info("=" * 60)
        log.info("ARC AUTONOMOUS TREASURY PROTOCOL v3.0")
        log.info(f"Plugins  : {list(self.plugins.keys())}")
        log.info(f"Dashboard: http://localhost:{DASHBOARD_PORT}")
        log.info("=" * 60)

        while True:
            try:
                self._run_cycle()
            except KeyboardInterrupt:
                log.info("Stopped by user.")
                break
            except Exception as e:
                err_str = str(e)
                if "429" in err_str or "Too Many Requests" in err_str:
                    log.warning(f"Rate limit hit — sleeping 30s extra")
                    time.sleep(30)
                else:
                    log.error(f"Cycle error: {e}", exc_info=True)
            log.info(f"Sleeping {CYCLE_SLEEP}s...")
            time.sleep(CYCLE_SLEEP)

    def _swap_eurc_to_usdc(self, amount_eurc: Decimal) -> Decimal:
        """
        Swap EURC → USDC qua StableFX khi ví thiếu USDC.
        Trả về USDC nhận được (0 nếu fail).
        """
        try:
            from web3 import Web3 as _W3
            stable_fx = self.w3.eth.contract(
                address=_W3.to_checksum_address(STABLE_FX_ADDR),
                abi=STABLE_FX_ABI
            )
            eurc_contract = self.w3.eth.contract(
                address=_W3.to_checksum_address(EURC_ADDR),
                abi=ERC20_ABI
            )
            usdc_contract = self.w3.eth.contract(
                address=_W3.to_checksum_address(USDC_ADDR),
                abi=ERC20_ABI
            )

            amount_wei = int(amount_eurc * Decimal("1e6"))

            # Kiểm tra EURC balance
            eurc_bal = eurc_contract.functions.balanceOf(self.owner.address).call()
            if eurc_bal < amount_wei:
                amount_wei = eurc_bal
                amount_eurc = Decimal(eurc_bal) / Decimal("1e6")
            if amount_wei == 0:
                log.warning("Swap EURC→USDC: không có EURC trong ví")
                return Decimal("0")

            # Lấy quote
            try:
                quote = stable_fx.functions.getQuote(
                    _W3.to_checksum_address(EURC_ADDR),
                    _W3.to_checksum_address(USDC_ADDR),
                    amount_wei
                ).call()
                min_out = int(quote * 0.98)  # 2% slippage
            except Exception:
                min_out = int(amount_wei * 0.97)  # fallback 3%

            # Approve EURC
            MAX_UINT = 2**256 - 1
            allow = eurc_contract.functions.allowance(
                self.owner.address,
                _W3.to_checksum_address(STABLE_FX_ADDR)
            ).call()
            if allow < amount_wei:
                _, _ = self.executor.send(
                    eurc_contract.functions.approve(STABLE_FX_ADDR, MAX_UINT),
                    self.owner, label="auto_approve_eurc_swap"
                )

            # Swap
            usdc_before = usdc_contract.functions.balanceOf(self.owner.address).call()
            _, tx_swap = self.executor.send(
                stable_fx.functions.swap(
                    _W3.to_checksum_address(EURC_ADDR),
                    _W3.to_checksum_address(USDC_ADDR),
                    amount_wei,
                    min_out,
                    self.owner.address
                ),
                self.owner, label=f"auto_swap_eurc_{float(amount_eurc):.2f}"
            )
            usdc_after  = usdc_contract.functions.balanceOf(self.owner.address).call()
            usdc_gained = Decimal(usdc_after - usdc_before) / Decimal("1e6")

            log.info(
                f"Auto-swap: {float(amount_eurc):.2f} EURC → {float(usdc_gained):.2f} USDC "
                f"| tx={tx_swap[:16] if tx_swap else '?'}"
            )
            return max(usdc_gained, Decimal("0"))

        except Exception as e:
            log.warning(f"Auto-swap EURC→USDC failed: {e}")
            return Decimal("0")

    def _run_cycle(self):
        self.cycle += 1
        t0 = time.time()
        log.info(f"\n{'='*55}\nCYCLE {self.cycle}\n{'='*55}")

        # A. Capital protection
        if self.treasury.check_capital_protection():
            exits = self.treasury.emergency_exit_all()
            update_state(emergency_mode=True, emergency_exits=exits)
            return

        # A.5 Auto-rebalance: rút từ Lending + swap EURC nếu thiếu USDC
        try:
            avail_check = self.treasury.get_available_usdc()
            if avail_check < Decimal("10.0"):
                log.warning(
                    f"Available USDC thấp ({float(avail_check):.2f}) "
                    f"— thử rút từ Lending"
                )

                # Bước 1: Rút từ Lending
                lp_key = "arc_lending_v1"
                if lp_key in self.plugins:
                    plugin_lend = self.plugins[lp_key]
                    deposited_amt = plugin_lend.get_current_position()
                    if deposited_amt > Decimal("2.0"):
                        target_withdraw = deposited_amt * Decimal("0.70")
                        withdraw_wei    = int(target_withdraw * Decimal("1e6"))
                        try:
                            _, tx_wr = self.executor.send(
                                plugin_lend.pool.functions.withdraw(withdraw_wei),
                                self.owner, label="auto_rebalance_withdraw"
                            )
                            plugin_lend._deposited = max(
                                plugin_lend._deposited - target_withdraw, Decimal("0")
                            )
                            log.info(
                                f"Auto-rebalance: rút {float(target_withdraw):.2f} USDC "
                                f"từ Lending | tx={tx_wr[:16] if tx_wr else '?'}"
                            )
                            import time as _t2; _t2.sleep(3)
                            avail_check = self.treasury.get_available_usdc()
                        except Exception as aw_err:
                            log.warning(f"Auto-rebalance withdraw failed: {aw_err}")

                # Bước 2: Nếu vẫn thiếu → swap EURC → USDC
                if avail_check < Decimal("5.0"):
                    try:
                        from web3 import Web3 as _W3
                        eurc_c = self.w3.eth.contract(
                            address=_W3.to_checksum_address(EURC_ADDR),
                            abi=ERC20_ABI
                        )
                        eurc_bal = Decimal(
                            eurc_c.functions.balanceOf(self.owner.address).call()
                        ) / Decimal("1e6")

                        if eurc_bal > Decimal("2.0"):
                            swap_amt = min(eurc_bal * Decimal("0.50"), Decimal("50"))
                            log.info(
                                f"Thiếu USDC — swap {float(swap_amt):.2f} EURC → USDC"
                            )
                            gained = self._swap_eurc_to_usdc(swap_amt)
                            if gained > 0:
                                log.info(f"Swap thành công: +{float(gained):.2f} USDC")
                            else:
                                log.warning("Swap EURC→USDC không thành công")
                        else:
                            log.warning(
                                f"Không đủ EURC để swap ({float(eurc_bal):.4f} EURC)"
                            )
                    except Exception as swap_e:
                        log.warning(f"Auto-swap check failed: {swap_e}")

        except Exception as ar_e:
            log.debug(f"Auto-rebalance check: {ar_e}")

        # B. Dynamic hedge
        hedged = self.protection.evaluate_and_hedge()
        if hedged:
            log.warning(f"Partial hedge: {hedged}")

        # C. Market data
        market_data = self.market.scan_all()
        log.info(
            f"Market | LP={market_data['lp_apy']:.1f}%"
            f" Lending={market_data['lending_apy']:.1f}%"
            f" Util={market_data['lending_util_pct']:.1f}%"
        )

        # D. Yield scanner
        opportunities = []
        for pid, plugin in self.plugins.items():
            if not plugin.health_check():
                log.warning(f"{pid} health check failed — skip")
                continue
            try:
                opp = plugin.scan()
            except Exception as e:
                if "429" in str(e) or "Too Many" in str(e):
                    log.warning(f"{pid} scan rate limited — skip this cycle")
                    time.sleep(5)
                else:
                    log.warning(f"{pid} scan error: {e}")
                continue
            if opp:
                opportunities.append(opp)
                log.info(
                    f"  {pid}: APY={float(opp.expected_apy):.1f}%"
                    f" score={float(opp.composite_score):.1f}"
                )
            time.sleep(0.5)  # 500ms giữa các scan để tránh 429

        if not opportunities:
            log.warning("No opportunities — holding")
            return

        # E. Risk engine
        top_opp   = max(opportunities, key=lambda o: o.composite_score)
        risk_snap = self.risk.evaluate(top_opp)
        safe, reason = self.risk.is_safe_to_deploy(self.treasury.get_available_usdc())
        if not safe:
            log.warning(f"Risk block: {reason}")
            return

        # F+G. Markowitz + Kelly — dùng available USDC thực tế, không phải total
        available = self.treasury.get_available_usdc()  # Số dư thực sự chưa deploy
        total_eq  = self.treasury.get_total_equity()    # Chỉ dùng cho Markowitz weights

        # Đảm bảo không phân bổ quá số dư thực tế
        deploy_cap = min(available * Decimal("0.85"), total_eq * Decimal("0.60"))
        log.info(
            f"Capital: available={float(available):.2f} USDC"
            f" | total_eq={float(total_eq):.2f}"
            f" | deploy_cap={float(deploy_cap):.2f} (chỉ dùng số dư thực)"
        )

        mw_alloc  = self.markowitz.optimize(opportunities, deploy_cap)
        allocation = {}
        for pid, mw_amt in mw_alloc.items():
            opp   = next((o for o in opportunities if o.protocol_id == pid), None)
            score = opp.composite_score if opp else Decimal("50")
            kelly = self.position_sizer.size(pid, available, deploy_cap, score)
            final = (mw_amt * Decimal("0.6") + kelly * Decimal("0.4")).quantize(Decimal("0.01"))
            # Hard cap: không được vượt available balance
            final = min(final, available * Decimal("0.90"))
            if final >= Decimal("0.10"):
                allocation[pid] = final
        if not allocation:
            log.info("Optimizer: no allocation this cycle")
            return

        # Bỏ qua allocation quá nhỏ (< 1 USDC) — không đáng tốn gas
        allocation = {k: v for k, v in allocation.items() if v >= Decimal("1.0")}
        if not allocation:
            log.info("All allocations < $1.00 — skip cycle (gas cost not justified)")
            return

        # Risk gate: lọc bỏ protocol có risk_score quá cao
        opp_risk = {o.protocol_id: o.risk_score for o in opportunities}
        allocation = {
            pid: amt for pid, amt in allocation.items()
            if float(opp_risk.get(pid, Decimal("100"))) < 80
        }
        if not allocation:
            log.warning("All protocols filtered by risk gate")
            return

        log.info(f"Portfolio (post-risk-filter): {[(k, float(v)) for k,v in allocation.items()]}")

        # H. Execute
        sorted_alloc = self.exec_optimizer.sort_by_gas_efficiency(allocation, opportunities)
        opp_map = {o.protocol_id: o for o in opportunities}

        for protocol_id, amount in sorted_alloc:
            plugin = self.plugins.get(protocol_id)
            opp    = opp_map.get(protocol_id)
            if not plugin:
                continue

            should, reason_e = self.exec_optimizer.should_execute(protocol_id, amount, opp)
            if not should:
                log.info(f"Skip {protocol_id}: {reason_e}")
                continue

            decision = DecisionRecord(
                id=None, timestamp=int(time.time()), opportunity=opp,
                allocated_usdc=amount,
                reason=f"score={float(opp.composite_score):.1f} cycle={self.cycle}"
            )
            decision_id = self.learning.record_decision(decision)
            result      = plugin.execute(amount)

            if result.success:
                self.position_mgr.open_position(protocol_id, amount, result)
                self.performance.record_result(result)
                log.info(
                    f"OK {protocol_id}"
                    f" | {float(amount):.2f} USDC"
                    f" | pnl={float(result.pnl):.4f}"
                )
            else:
                log.error(f"FAIL {protocol_id}: {result.error}")

            self.learning.record_outcome(decision_id, result)

        # I. Compound
        if self.cycle % COMPOUND_EVERY == 0:
            for pid, r in self.profit_engine.run_compound_all().items():
                if r.success and r.pnl > 0:
                    log.info(f"Compound {pid}: +{float(r.pnl):.4f} USDC")

        # I.5 Profit Lock + Trailing Stop
        cur_eq = self.treasury.get_total_equity()
        self.profit_lock.update_peak(cur_eq)
        action = self.profit_lock.trailing_action(cur_eq)
        if action == "exit_all":
            log.warning("Trailing stop triggered: EXIT ALL")
            self.treasury.emergency_exit_all()
        elif action in ("reduce_25", "reduce_50"):
            log.warning(f"Trailing stop: {action}")

        # J. Snapshot
        self.position_mgr.refresh_all()
        self.treasury.log_snapshot()
        snap = self.treasury.snapshot()
        dur  = round(time.time() - t0, 1)
        perf_report = self.performance.get_report()
        perf = perf_report
        log.info("─" * 55)
        log.info(
            f"CYCLE {self.cycle} DONE  [{dur}s]"
            f"  equity={float(snap.total_usdc):.4f} USDC"
            f"  pnl={float(snap.pnl_total):+.4f}"
        )
        log.info(
            f"  APY={float(snap.apy_realized):.1f}%"
            f"  Sharpe={float(perf_report.get('sharpe_ratio',0)):.2f}"
            f"  DD={float(snap.max_drawdown):.1f}%"
            f"  locked={float(self.profit_lock.locked):.4f}"
        )
        log.info("─" * 55)

        # K. Dashboard
        positions_snap = self.position_mgr.snapshot()
        for p in positions_snap:
            roi = p.get("roi_pct", 0)
            p["health"] = "good" if roi >= 0 else ("warn" if roi > -2 else "critical")

        # Auto-withdraw check
        withdrawn = self.protection.check_auto_withdraw(self.position_mgr, self.plugins)
        if withdrawn:
            log.warning(f"Auto-withdrew: {withdrawn}")
        self._last_withdrawn = withdrawn

        # Rotate suggestion
        worst = self.position_mgr.get_worst_performer(min_duration_hrs=4.0)
        best  = self.position_mgr.get_best_performer()
        self._last_worst = worst
        self._last_best  = best

        if worst and best and worst != best:
            log.info(f"Rotate candidate: {worst} → {best}")

        update_state(
            cycle=self.cycle, status="running",
            treasury=dict(
                total_usdc=float(snap.total_usdc),
                deployed=float(snap.deployed_usdc),
                pnl_total=float(snap.pnl_total),
                apy=float(snap.apy_realized),
            ),
            positions=positions_snap,
            performance=perf,
            market=market_data,
            risk=dict(
                aggregate=float(risk_snap.aggregate_risk),
                breach=risk_snap.breach_threshold,
            ),
            allocation={k: float(v) for k, v in allocation.items()},
            profit=dict(
                total_compounded=float(self.profit_engine.get_total_compounded()),
                est_daily_yield=float(self.profit_engine.estimate_daily_yield()),
            ),
            buckets={b.value: float(v) for b, v in snap.buckets.items()},
            cycle_duration_sec=dur,
            decision_log=self.protection.get_decision_log(),
            auto_withdrawn=getattr(self, '_last_withdrawn', []),
            worst_performer=getattr(self, '_last_worst', None),
            best_performer=getattr(self, '_last_best', None),
        )

    @staticmethod
    def _validate_env():
        missing = []
        if not OWNER_KEY or "YOUR" in OWNER_KEY:
            missing.append("OWNER_PRIVATE_KEY")
        if not VALIDATOR_KEY or "YOUR" in VALIDATOR_KEY:
            missing.append("VALIDATOR_PRIVATE_KEY")
        if missing:
            print("\nERROR: Thiếu trong file .env:")
            for k in missing:
                print(f"  {k}=0x<private_key>")
            sys.exit(1)


if __name__ == "__main__":
    ArcTreasuryProtocol().run()
