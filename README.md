# ArcPilot — Autonomous AI Treasury Manager on Arc Network

> 🏆 Arc Hackathon 2026 · Đường dẫn Kinh tế Đại lý

ArcPilot is an autonomous AI agent that discovers, evaluates, and manages capital across DeFi protocols on Arc Network using programmable USDC.

## 🤖 What it does

ArcPilot runs 24/7, every cycle (3 minutes) it:

1. **Scans** market data across 4 protocols (LP, Lending, ERC-8183 Jobs, Arbitrage)
2. **Allocates** capital using Markowitz Mean-Variance + Kelly Criterion AI
3. **Executes** on-chain transactions with full safety stack
4. **Learns** from outcomes with time-decay self-learning engine
5. **Protects** capital with 9-dimension risk engine + trailing stops

## 📊 Live Results (Arc Testnet)

| Metric | Value |
|--------|-------|
| Treasury managed | $714 USDC |
| Jobs completed | #160,000+ |
| Job win rate | 68% |
| Lending APY | 8% |
| Lines of code | 4,729 |
| Classes | 42 |

## 🔌 Protocols

| Plugin | APY | Description |
|--------|-----|-------------|
| SimpleLP | ~40% | USDC/EURC liquidity pool |
| LendingPool | 8% | USDC lending with auto-rebalance |
| ERC-8183 Jobs | ~1 USDC/job | On-chain task lifecycle |
| Arbitrage | spread >10bps | LP ↔ StableFX price gaps |

## 🧠 AI Architecture

```
Market Scan → Risk Engine (9D) → Markowitz+Kelly → Execute → Self-Learning
```

- **Markowitz Mean-Variance**: portfolio optimization with correlation penalty
- **Kelly Criterion**: position sizing (60/40 blend with Markowitz)
- **Self-Learning**: time-decay 7 days, execution quality score 0-100
- **Capital Protection**: trailing stop 3 levels (10/15/20% drawdown)
- **Auto-rebalance**: withdraw Lending + swap EURC→USDC when capital low

## 🌐 Network

- **Chain**: Arc Testnet (Chain ID: 5042002)
- **RPC**: https://rpc.testnet.arc.network
- **Explorer**: https://testnet.arcscan.app

## 📜 Contracts

| Contract | Address |
|----------|---------|
| SimpleLP | 0xB768F8058846d1364f64F76b88E41a59775a9097 |
| LendingPool | 0xF7e74A6888f330419bf92FEd90b85A239a87Beb5 |
| USDC | 0x3600000000000000000000000000000000000000 |
| EURC | 0x89B50855Aa3bE2F677cD6303Cec089B5F319D72a |
| AgenticCommerce | 0x0747EEf0706327138c69792bF28Cd525089e4583 |
| StableFX | 0x867650F5eAe8df91445971f14d89fd84F0C9a9f8 |

## 🚀 Quick Start

```bash
# 1. Clone
git clone https://github.com/YOUR_USERNAME/arcpilot

# 2. Install
pip install web3 eth-account python-dotenv flask flask-cors requests

# 3. Config
cp .env.example .env
# Fill OWNER_PRIVATE_KEY and VALIDATOR_PRIVATE_KEY

# 4. Run
python arc_treasury_all_in_one.py

# Dashboard: http://localhost:8888
```

## ⚙️ Configuration (.env)

```env
OWNER_PRIVATE_KEY=0x...
VALIDATOR_PRIVATE_KEY=0x...
ARC_RPC_URLS=https://rpc.testnet.arc.network,https://arc-testnet.drpc.org
ARC_CHAIN_ID=5042002
CYCLE_SLEEP=180
JOB_BUDGET_USDC=1.0
DASHBOARD_PORT=8888
```

## 🏗️ Tech Stack

- **Python 3.11+** — core bot
- **Web3.py 6.x** — blockchain interaction
- **Flask** — web dashboard API
- **SQLite** — performance tracking DB
- **EIP-1559** — gas management

## 👤 Author

**Binh Lê** — Freelance digital marketer & Web3 automation  
Đà Nẵng, Vietnam

---

*Built for Arc Hackathon 2026 · Agent Economy Track*
