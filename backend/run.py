"""量化后端 · 启动脚本
用法：
  python3 run.py            # 启动 API 服务（默认 127.0.0.1:8000，reload 模式，仅本机可访问）
  python3 run.py --lan      # 监听 0.0.0.0:8000，同一局域网内其他设备（手机/平板/电脑）可访问
  python3 run.py --no-reload  # 启动 API 服务（禁用热重载，避免代码改动杀掉回测线程）
  python3 run.py --test     # 只跑一次真实回测自测，不启动服务
"""
import sys
import os

# 保证能 import app 包
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def self_test():
    """用真实数据跑一次回测，验证引擎正常。"""
    from app.engine import backtest_engine as be
    params = {
        "pool": "沪深300",
        "start": "2019-01-01",
        "end": "2026-05-31",
        "topN": 20,
        "freq": "月度",
        "factor_type": "factor",
        "fact_cfg": {"factors": "PE,PB,ROE", "weight": "等权"},
        "stop_loss": "-10%",
        "take_profit": "+30%",
        "benchmark": "000300",
    }
    print("开始真实回测自测 ...")
    r = be.run_backtest(params)
    if not r.get("success"):
        print("回测失败:", r.get("message"))
        return 1
    print("回测成功！")
    m = r["metrics"]
    keys = [
        ("总收益率", "%", m["total_return"] * 100),
        ("年化收益", "%", m["annual_return"] * 100),
        ("最大回撤", "%", m["max_drawdown"] * 100),
        ("夏普比率", "", m["sharpe"]),
        ("胜率", "%", m["win_rate"] * 100),
        ("盈亏比", "", m["profit_loss_ratio"]),
        ("基准收益", "%", m["benchmark_return"] * 100),
        ("超额收益", "%", m["excess_return"] * 100),
        ("交易次数", "", m["trade_count"]),
    ]
    for name, unit, v in keys:
        line = f"  {name}: "
        if unit == "%":
            line += f"{v:+.2f}%"
        else:
            line += f"{v}"
        print(line)
    print(f"  净值点数: {len(r['nav'])}, 交易记录: {len(r['trades'])}")
    # 展示前几条交易
    print("  前3条交易:")
    for t in r["trades"][:3]:
        print("   ", t)
    return 0


def _reap_orphan_backends():
    """IT-225-D（P1 治理）：启动前收割孤儿量化后端进程。

    现象：后端主进程消亡后，其遗留子进程（调度器派生的 daily_pipeline / sync_* 等
    同步脚本，或 uvicorn worker）父进程也随之消失而成孤儿（PPID=1），仍持有
    bt_results.duckdb 写锁 → 新后端在 start_scheduler() 前的初始化块抛
    「Conflicting lock」被外层 try/except 静默吞掉 → 调度器未挂载，接口 / 计划表
    读写正常但每日自动续更永不触发（极具迷惑性）。

    本函数仅收割「父进程已死（PPID=1）且命令行命中本项目量化后端 / 同步脚本」的
    进程；正常运行的后端（有父进程）不受影响，前端 http.server（命令行不含匹配串）
    亦不受影响。返回收割数量。
    """
    patterns = (
        "app.main:app", "run.py", "daily_pipeline.py",
        "factor_decay_monitor.py", "daily_l2amo16_mootdx.py",
        "sync_index_kline.py", "sync_stock_list.py", "sync_northbound.py",
        "sync_margin.py", "sync_financial.py", "sync_core_factors.py",
        "batch_evolve_all.py", "monitor_batch_parallel",
    )
    try:
        import subprocess as _sp
        out = _sp.run(["ps", "-eo", "pid,ppid,command"],
                      capture_output=True, text=True).stdout
    except Exception:  # noqa: BLE001
        return 0
    self_pid = os.getpid()
    orphans = []
    for line in out.splitlines()[1:]:
        parts = line.split(None, 2)
        if len(parts) < 3 or parts[1] != "1":
            continue
        pid, cmd = parts[0], parts[2]
        try:
            if int(pid) == self_pid:
                continue
        except ValueError:
            continue
        if any(p in cmd for p in patterns):
            orphans.append(pid)
    for pid in orphans:
        try:
            os.kill(int(pid), 9)
            print(f"[孤儿收割] 已结束残留后端进程 PID={pid}")
        except Exception:  # noqa: BLE001
            pass
    if orphans:
        print(f"[孤儿收割] 共收割 {len(orphans)} 个孤儿进程，"
              "避免持 bt_results.duckdb 写锁导致调度器静默未挂载")
    return len(orphans)


def run_server(no_reload=False, lan=False):
    import uvicorn
    _reap_orphan_backends()
    host = "0.0.0.0" if lan else "127.0.0.1"
    scope = "（局域网可访问）" if lan else "（仅本机）"
    print(f"启动量化后端 API {scope} ... 监听 {host}:8000  文档: http://127.0.0.1:8000/docs")
    uvicorn.run("app.main:app", host=host, port=8000, reload=not no_reload)


if __name__ == "__main__":
    if "--test" in sys.argv:
        sys.exit(self_test())
    run_server(no_reload="--no-reload" in sys.argv, lan="--lan" in sys.argv)