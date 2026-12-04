"""
Complete Trading System Integration

Ties together all components:
- User configuration (with system limit clamping)
- Strategy families (with required outputs)
- Safety engine (4-layer protection)
- Risk budget & position sizing
- Account protection

This is the master orchestrator that ensures:
1. Users can't configure unsafe settings
2. Strategies output all required data
3. Safety stack protects on every trade
"""
import logging
import time
import uuid
import json
from typing import Optional, Dict, Any

from shared_lib.persistence.db import DB, utc_now_iso
from app.risk.system_limits import (
    SystemLimits,
    UserConfigurableLimits,
    ConfigValidator,
    RiskLevel
)
from app.strategy.strategy_framework import (
    BaseStrategy,
    StrategyOutput,
    Signal,
    StrategyRegistry,
    StrategyFamily
)
from app.risk.safety_engine import SafetyEngine, SafetyConfig, SafetyDecision
from app.risk.risk_budget import RiskBudgetEngine, RiskBudgetConfig
from app.risk.account_protection import AccountProtection
from app.risk.market_analyzer import MarketAnalyzer
from app.risk.broker_health import BrokerHealthMonitor
from app.policy.policy_engine import PolicyEngine, PolicyContext, Action, ReasonCode, RISK_PROFILES
from app.policy.policy_engine import RiskLevel as ProfileLevel

#: Plans whose structural geometry production preserves exactly.
CATI_STRUCTURAL_FAMILIES = frozenset({"RESIDUAL_MOMENTUM_PORTFOLIO_TOP1", "DEMO_CERTIFICATION"})

logger = logging.getLogger(__name__)


class TradingOrchestrator:
    """
    Master orchestrator for the complete trading system.
    
    Workflow:
    1. User creates configuration → Validate & clamp to system limits
    2. Strategy generates signal → Validate required outputs
    3. For each signal → Run through 4-layer safety stack
    4. If all pass → Execute trade
    5. Post-trade → Update protection state
    """
    
    def __init__(
        self,
        config_id: str,
        user_config: UserConfigurableLimits,
        strategy_id: str,
        broker_id: str,
        **kwargs
    ):
        self.config_id = config_id
        self.user_config = user_config
        self.strategy_id = strategy_id
        self.broker_id = broker_id
        self.effective_policy = kwargs.get("effective_policy")
        
        # Initialize components
        self.db = DB()
        self.system_limits = SystemLimits()
        self.config_validator = ConfigValidator(self.system_limits)
        
        # Validate and clamp user configuration
        self.validated_config, self.config_warnings = self._validate_config()

        # Risk profile: the CURRENT PolicyEngine profile supplies the
        # compound-risk limit (stop fraction x ACTUAL leverage). The deprecated
        # RiskPolicy's fixed-10x stop derivation is not an authority here: the
        # absolute stop bound is SystemLimits.max_stop_loss_pct.
        self.risk_profile = RISK_PROFILES[ProfileLevel(str(getattr(self.validated_config.risk_level, "value",
                                                                   self.validated_config.risk_level)))]
        logger.info(f"Resolved risk profile: {self.risk_profile.label} "
                    f"(compound risk {self.risk_profile.max_compound_risk_pct:.1%} at actual leverage)")
        
        # Runtime dependency injection accepts only CATI metadata. Historical
        # strategy objects cannot regain signal authority through this container.
        from app.trading_intelligence.integration.runtime_binding import CatiRuntimeBinding
        injected = kwargs.get("strategy_instance")
        self.strategy_id = "cati"
        self.strategy = injected if isinstance(injected, CatiRuntimeBinding) else CatiRuntimeBinding()

        # Initialize safety components
        self._init_safety_stack()
        
        # Initialize market analyzer and broker monitor
        self.market_analyzer = MarketAnalyzer()
        # Increase time drift tolerance to 30s to handle local machine clock skew
        self.broker_monitor = BrokerHealthMonitor(max_time_drift_ms=30000)
        
        # Stop-loss cooldown memory map (Symbol -> Unix Expiration Timestamp)
        self._stop_loss_cooldowns: Dict[str, float] = {}
        self._cooldown_duration_sec = 40.0 # ~2 candles on the HTF map
        self._current_regimes: Dict[str, str] = {} # Per-symbol regime tracking for dynamic safety
        
        logger.info(f"Trading orchestrator initialized for config {config_id}")
        if self.config_warnings:
            for warning in self.config_warnings:
                logger.warning(f"Config clamped: {warning}")


    def _validate_config(self) -> tuple[UserConfigurableLimits, list]:
        """Validate and clamp user configuration to system limits."""
        validated, warnings = self.config_validator.validate_and_clamp(self.user_config)
        return validated, warnings

    def update_allowed_symbols(self, symbols, *, leverage: float | None = None) -> None:
        """Re-validate for a changed market universe, with the same per-asset clamps.

        Every managed symbol gets the bot's requested leverage, clamped by
        SystemLimits to its own asset class (major / alt / meme / stable) --
        a broad universe never inherits the majors' ceiling.
        """
        wanted = [str(s).strip().upper() for s in symbols if str(s).strip()]
        if wanted == [str(s).upper() for s in (self.user_config.allowed_symbols or [])]:
            return
        base = float(leverage) if leverage else max(
            [float(v) for v in (self.user_config.requested_leverage or {}).values()] or [10.0]
        )
        self.user_config.requested_leverage = {s: int(base) for s in wanted}
        self.user_config.allowed_symbols = list(wanted)
        self.validated_config, self.config_warnings = self._validate_config()
    


    # ...

    def _init_safety_stack(self):
        """Initialize the 4-layer safety stack."""
        # Create risk budget config from validated user settings
        risk_config = self._create_risk_budget_config()
        self.risk_budget = RiskBudgetEngine(risk_config)
        
        # Account protection
        self.protection = AccountProtection(self.db)
        
        # Safety engine configuration
        # ✅ USE DYNAMIC POLICY limits where applicable (Layer C)
        safety_config = SafetyConfig(
            max_leverage=self._get_max_leverage_for_symbols(),
            max_trades_per_day=self.system_limits.max_trades_per_day,
            min_margin_buffer_pct=0.30,
            
            # Absolute system stop bound; compound risk at actual leverage.
            max_stop_distance_pct=self.system_limits.max_stop_loss_pct,
            max_compound_risk_pct=self.risk_profile.max_compound_risk_pct,
            
            # ✅ CIRCUIT BREAKER: More forgiving settings
            max_order_failures=3 if self.validated_config.strict_circuit_breakers else 5,
            max_slippage_pct=0.015 if self.validated_config.strict_circuit_breakers else 0.02,
            liquidation_margin_ratio_threshold=self.system_limits.emergency_margin_ratio_threshold,
            circuit_breaker_cooldown_minutes=10 if self.validated_config.strict_circuit_breakers else 5
        )
        
        # Create safety engine
        self.safety = SafetyEngine(
            self.db,
            self.risk_budget,
            self.protection,
            safety_config,
        )
        
        # Create policy engine
        self.policy_engine = PolicyEngine(
            budget_engine=self.risk_budget,
            max_stop_distance_pct=self.system_limits.max_stop_loss_pct,
        )
    
    def _create_risk_budget_config(self) -> RiskBudgetConfig:
        """Create risk budget config from user settings."""
        # Get max risk per trade based on risk level
        max_risk_per_trade = (
            float(self.effective_policy.risk_per_trade)
            if self.effective_policy is not None
            else self.config_validator.get_risk_per_trade_limit(self.validated_config.risk_level)
        )
        
        # Map risk level to portfolio risk
        if self.validated_config.risk_level == RiskLevel.LOW:
            portfolio_risk = 0.02
            margin_usage = 0.35
            base_slots = 3
            max_slots = 10
        elif self.validated_config.risk_level == RiskLevel.HIGH:
            portfolio_risk = 0.10
            margin_usage = 0.65
            base_slots = 8
            max_slots = 20
        else:  # MEDIUM
            portfolio_risk = 0.05
            margin_usage = 0.50
            base_slots = 5
            max_slots = 15
        
        # Clamp to user's max positions if lower
        max_slots = min(max_slots, self.validated_config.max_open_positions)
        
        return RiskBudgetConfig(
            # No component-level daily limit: the account-wide runtime enforces
            # the resolved bot policy; no hidden default is substituted here.
            portfolio_risk_pct=(portfolio_risk if self.validated_config.max_daily_loss_pct is None
                                else min(portfolio_risk, self.validated_config.max_daily_loss_pct)),
            per_trade_risk_pct=max_risk_per_trade,
            max_margin_usage_pct=margin_usage,
            base_slots=base_slots,
            max_slots=max_slots
        )
    
    def _get_max_leverage_for_symbols(self) -> float:
        """Get maximum leverage across all allowed symbols."""
        max_leverage = 10.0  # Safe default
        
        for symbol in self.validated_config.allowed_symbols:
            if symbol in self.validated_config.requested_leverage:
                max_leverage = max(max_leverage, self.validated_config.requested_leverage[symbol])
        
        return max_leverage


    
    def process_trading_opportunity(
        self,
        symbol: str,
        klines: list,
        current_price: float,
        current_equity: float,
        margin_used: float,
        margin_available: float,
        open_positions: int,
        client,
        **kwargs
    ) -> Dict[str, Any]:
        """Retired scalar entry interface; CATI TradePlans use process_trade_plan."""
        return {
            "symbol": symbol, "decision": "blocked",
            "reason": "LEGACY_SCALAR_ENTRY_PATH_REMOVED",
            "details": {"authority_owner": "NONE", "execution_attempted": False},
        }

    def process_trade_plan(
        self,
        plan,
        *,
        now_ms: int,
        market_reference,
        broker_health,
        reservation_state,
        venue_capabilities,
        klines: list,
        current_equity: float,
        margin_used: float,
        margin_available: float,
        open_positions: int,
        client=None,
        atr: Optional[float] = None,
        runtime_session_id: Optional[str] = None,
        **kwargs,
    ) -> Dict[str, Any]:
        """CATI-native entry into the EXISTING hard-risk / sizing stack
        (Section 20.1). NOT promoted: nothing in the runtime calls this;
        the CATI execution boundary does, and only when
        CATI_ACTIVE_EXECUTION_ENABLED is explicitly set.

        Starts from an already-built, immutable TradePlan and SKIPS
        ``strategy.analyze()``, the Master Ensemble and the V2 adaptive
        confidence threshold. Everything else is the same code the V2 path
        runs (``_pre_signal_gates`` + ``_evaluate_hard_risk``): stop-loss
        cooldown, allowed symbols, Layer A (daily loss, adaptive daily risk
        incl. the hard daily equity cap, drawdown, leverage, KYC/readiness,
        broker health), PolicyEngine sizing, Layer B, Layer C. CATI cannot
        override any of it and plan quality never loosens a limit.

        Returns the same result shape as ``process_trading_opportunity`` plus
        ``risk_decision`` (CATI RiskDecision EVIDENCE of this verdict). Slot
        and account-margin reservation stay with the executor, at submission.
        """
        from app.trading_intelligence.execution.risk_evidence import (
            allocation_basis, build_risk_decision,
        )
        from app.trading_intelligence.contracts.execution import RiskRejectionFamily, RiskStage
        from app.trading_intelligence.trade_plan.validation import (
            validate_trade_plan_for_submission, verify_trade_plan_integrity,
        )

        symbol = plan.instrument_key.venue_symbol
        observability = {
            "bot_instance_id": plan.bot_instance_id, "user_id": plan.user_id,
            "broker_account_id": plan.broker_account_id, "market_type": kwargs.get("market_type", "UNKNOWN"),
            "mode": kwargs.get("execution_mode", "paper"), "symbol": symbol, "timeframe": kwargs.get("timeframe"),
            "strategy_id": "CATI_TRADE_PLAN", "run_id": plan.run_id, "cycle_id": plan.cycle_id,
            "trace_id": kwargs.get("trace_id"), "signal_source": "cati_trade_plan",
            "trade_plan_id": plan.trade_plan_id, "trade_plan_hash": plan.trade_plan_hash,
            "runtime_session_id": runtime_session_id, "session_status": None, "risk_evaluated": False,
            "risk_allowed": None, "sizing_evaluated": False, "execution_attempted": False, "fill_recorded": False,
        }
        result: Dict[str, Any] = {"symbol": symbol, "decision": "no_action", "reason": "",
                                  "trade_plan_id": plan.trade_plan_id, "details": {"observability": observability}}
        alloc = allocation_basis(getattr(self, "validated_config", None))

        def rejected(codes, family=None, *, trade_params=None):
            result["decision"] = "blocked"
            result["risk_decision"] = build_risk_decision(
                plan, approved=False, stage=RiskStage.PRE_EXECUTION.value, reason_codes=codes,
                decision_time=now_ms, runtime_session_id=runtime_session_id, trade_params=trade_params,
                allocation=alloc, rejection_family=family)
            return result

        # 20.3 -- immediately before hard risk: hash integrity + Section 18 validator
        if not verify_trade_plan_integrity(plan):
            result["reason"] = "TRADE_PLAN_HASH_MISMATCH"
            return rejected(("TRADE_PLAN_HASH_MISMATCH",), RiskRejectionFamily.PREVALIDATION.value)
        residual = plan.setup_family == "RESIDUAL_MOMENTUM_PORTFOLIO_TOP1"
        cost_rates = kwargs.pop("entry_cost_rates", None)
        order_book = kwargs.pop("order_book", None)
        broker_max_leverage = kwargs.pop("broker_max_leverage", None)
        instrument_filters = kwargs.pop("instrument_filters", None) or {}
        signal_strength = kwargs.pop("signal_strength", 1)
        open_risk_usdt = kwargs.pop("open_risk_usdt", 0)
        system_max_notional_usdt = kwargs.pop("system_max_notional_usdt", None)
        # Frozen residual plans: the next-open reference is evidence, and live
        # validity is judged from current-price economics below.
        validation = validate_trade_plan_for_submission(
            plan, now_ms, market_reference, broker_health, reservation_state, venue_capabilities,
            live_entry_economics=residual)
        result["details"]["prevalidation"] = {"status": validation.status, "reason_codes": list(validation.reason_codes)}
        if not validation.valid:
            result["reason"] = f"PREVALIDATION_{validation.status}"
            self.record_decision(
                symbol=symbol, run_id=plan.run_id, strategy_signal_json=json.dumps({"trade_plan_id": plan.trade_plan_id}),
                risk_gate_decision_json=json.dumps({**observability, "reason_code": result["reason"],
                                                    "reason_detail": list(validation.reason_codes)}),
                sizing_decision_json="{}", protection_decision_json="{}", final_action="blocked")
            return rejected((f"PREVALIDATION_{validation.status}",) + tuple(validation.reason_codes),
                            RiskRejectionFamily.PREVALIDATION.value)

        blocked = self._pre_signal_gates(symbol, result, {**kwargs, "run_id": plan.run_id})
        if blocked is not None:
            code = "SYMBOL_NOT_ALLOWED" if "not in allowed" in str(blocked.get("reason")) else "STOP_LOSS_COOLDOWN"
            return rejected((code,))

        # The plan's own geometry -- never a strategy signal.
        price = float(market_reference.price)
        long_side = plan.side == "LONG"
        inv = float(plan.structural_invalidation_price)
        stop_distance = abs(price - inv) / price
        target = None
        if plan.target_zones:
            z = plan.target_zones[0]
            target = z.price_high if long_side else z.price_low
        # Every CATI TradePlan: the stop is never moved, the absolute system
        # stop bound applies, and leverage is RESOLVED under the user maximum.
        limits = self.system_limits
        if residual:
            from app.trading_intelligence.execution.entry_economics import evaluate_entry_economics
            if not cost_rates or target is None:
                result["reason"] = "CATI_ENTRY_COST_RATES_REQUIRED"
                return rejected((result["reason"],), RiskRejectionFamily.PREVALIDATION.value)
            economics = evaluate_entry_economics(
                side=plan.side, price=price, reference=float(plan.entry_reference), stop=inv, target=target,
                min_reward_risk=self._min_reward_risk(),
                min_stop_fraction=limits.min_stop_loss_pct, max_stop_fraction=limits.max_stop_loss_pct,
                fee=cost_rates["fee"], half_spread=cost_rates["half_spread"], slippage=cost_rates["slippage"],
                funding_buffer=cost_rates.get("funding_per_8h", 0.0) * 6)
            result["details"]["entry_economics"] = economics.evidence()
            if not economics.valid:
                result["reason"] = economics.reason
                return rejected((economics.reason,), RiskRejectionFamily.PREVALIDATION.value)
        elif stop_distance > limits.max_stop_loss_pct:
            result["reason"] = "CATI_STRUCTURAL_STOP_EXCEEDS_SYSTEM_MAX"
            return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
        # User margin is authoritative; the user's leverage is a MAXIMUM.
        from app.trading_intelligence.execution.leverage import resolve_cati_leverage
        requested = float(self.validated_config.requested_leverage.get(symbol, 10.0) or 10.0)
        user_max = float(getattr(self.effective_policy, "max_leverage", 0.0) or requested)
        leverage_resolution = resolve_cati_leverage(
            stop_fraction=stop_distance, user_max=user_max,
            asset_class_max=self.config_validator._get_max_leverage_for_asset(
                self.config_validator._classify_asset(symbol)),
            compound_risk_limit=self.risk_profile.max_compound_risk_pct,
            broker_symbol_max=broker_max_leverage,
            slippage_fraction=(cost_rates or {}).get("slippage", 0.0))
        result["details"]["leverage_resolution"] = leverage_resolution.evidence()
        if not leverage_resolution.ok:
            result["reason"] = leverage_resolution.reason
            return rejected((leverage_resolution.reason,), RiskRejectionFamily.SIZING.value)
        kwargs["resolved_leverage"] = leverage_resolution.leverage
        # Step 1.4 -- risk-based deployments: ONE sizing formula (budget x risk /
        # stop distance), every cap applied as a ceiling, blocked below the
        # exchange minimum. The result enters the existing hard-risk chain as
        # this trade's margin; Layer A/B/C, the preflight and the capital ledger
        # still run unchanged and can only shrink or reject it.
        policy = getattr(self, "effective_policy", None)
        if policy is not None and str(getattr(policy, "position_allocation_type", "") or "").lower() == "risk_based":
            from app.trading_intelligence.execution.risk_sizing import effective_budget, size_risk_based
            try:
                budget = effective_budget(budget_type=getattr(policy, "capital_allocation_type", "fixed_amount"),
                                          budget_value=policy.capital_budget, account_equity=current_equity)
                sizing = size_risk_based(
                    budget_usdt=budget, risk_fraction=policy.risk_per_trade, stop_distance_fraction=stop_distance,
                    price=price, leverage=leverage_resolution.leverage,
                    leverage_ceiling=getattr(policy, "leverage_ceiling", None) or policy.max_leverage,
                    signal_strength=signal_strength, max_position_usdt=getattr(policy, "max_position_usdt", None),
                    free_margin_usdt=margin_available, open_risk_usdt=open_risk_usdt,
                    max_open_risk_fraction=getattr(policy, "max_open_risk_fraction", None),
                    system_max_notional_usdt=system_max_notional_usdt,
                    min_notional=instrument_filters.get("min_notional"), qty_step=instrument_filters.get("qty_step"),
                    min_qty=instrument_filters.get("min_qty"), max_qty=instrument_filters.get("max_qty"),
                    contract_multiplier=instrument_filters.get("contract_multiplier") or 1)
            except ValueError as exc:
                result["reason"] = str(exc).split(":")[0]
                return rejected((str(exc),), RiskRejectionFamily.SIZING.value)
            result["details"]["risk_based_sizing"] = sizing.evidence()
            if not sizing.approved:
                result["reason"] = sizing.reason
                return rejected((sizing.reason,), RiskRejectionFamily.SIZING.value)
            kwargs["resolved_leverage"] = sizing.leverage
            kwargs["risk_based_sizing"] = sizing
        elif policy is not None and str(getattr(policy, "position_allocation_type", "") or "").lower() == "percent_balance":
            # A percentage position allocation ("% of balance" in the deployment form) is a fixed position
            # NOTIONAL per trade: that percentage of the account balance the bot may use -- the equity,
            # bounded by the bot's own capital budget (min(equity, budget), as ``AccountLimits.capital_basis``;
            # a percentage budget is resolved against this cycle's equity). The same quantity every executor
            # cap reads it as: the exposure guard (equity x pct, notional) and the capital ledger (budget x pct
            # as margin) both hold it, so nothing downstream cuts it. It enters hard risk as this trade's fixed
            # margin at the resolved leverage. Before this branch the percentage never reached sizing on the
            # CATI path (the plan was sized as ``atr_risk``). Never resized; L-08 refuses an order that risks
            # too much.
            from app.trading_intelligence.execution.risk_sizing import effective_budget
            try:
                budget = effective_budget(budget_type=getattr(policy, "capital_allocation_type", "fixed_amount"),
                                          budget_value=policy.capital_budget, account_equity=current_equity)
                pct = float(policy.position_allocation_value)
                basis = min(float(current_equity), float(budget))
            except (TypeError, ValueError) as exc:
                result["reason"] = str(exc).split(":")[0]
                return rejected((str(exc),), RiskRejectionFamily.SIZING.value)
            notional_target = basis * pct / 100.0 if 0 < pct <= 100 and basis > 0 else 0.0
            if not notional_target > 0:
                result["reason"] = "PERCENT_ALLOCATION_MARGIN_UNRESOLVED"
                return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
            margin = notional_target / float(leverage_resolution.leverage)
            result["details"]["percent_allocation"] = {
                "capital_budget_usdt": float(budget), "equity_usdt": float(current_equity), "basis_usdt": basis,
                "allocation_pct": pct, "notional_usdt": notional_target, "margin_usdt": margin,
                "leverage": leverage_resolution.leverage}
            kwargs["allocation_margin_usdt"] = margin
        elif policy is not None and str(getattr(policy, "position_allocation_type", "") or "").lower() == "fixed_amount":
            # A fixed amount per trade is the customer's CEILING on margin, never a promise to risk it all. The
            # margin is shrunk (never raised) so the planned loss at the stop stays inside the system per-trade
            # risk ceiling, with headroom for slippage. The saved setting is not rewritten, an order is never
            # inflated, and the shrink is recorded in the evaluation (``fixed_amount_ceiling``).
            from shared_lib.risk_levels import SYSTEM_PER_TRADE_RISK_CEILING_PCT
            try:
                user_margin = float(policy.position_allocation_value)
                lev = float(leverage_resolution.leverage)
                equity_f = float(current_equity)
                ceiling_pct = min(float(SYSTEM_PER_TRADE_RISK_CEILING_PCT),
                                  float(getattr(policy, "risk_per_trade", None) or 1.0) * 100.0)
            except (TypeError, ValueError) as exc:
                result["reason"] = "FIXED_ALLOCATION_UNRESOLVED"
                return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
            if not (user_margin > 0 and lev >= 1 and equity_f > 0 and stop_distance > 0):
                result["reason"] = "FIXED_ALLOCATION_UNRESOLVED"
                return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
            # 0.8 keeps slippage and the spread from pushing the executable-price risk over the ceiling
            max_loss = equity_f * ceiling_pct / 100.0 * 0.8
            margin_cap = max_loss / stop_distance / lev
            margin = min(user_margin, margin_cap)
            step = float(instrument_filters.get("qty_step") or 0.0)
            if margin < user_margin and step > 0 and price > 0:
                # A shrunk size is small, so exchange step rounding would be material and preflight would refuse it.
                # Round the quantity DOWN to the step here (never up), leaving one step of headroom for the
                # executor's pre-entry margin buffer, and take the margin from that exact quantity.
                steps = int(margin * lev / price / step) - 1
                if steps < 1:
                    result["reason"] = "RISK_SIZE_BELOW_EXCHANGE_MINIMUM"
                    result["details"]["fixed_amount_ceiling"] = {
                        "user_margin_usdt": user_margin, "margin_cap_usdt": margin_cap, "leverage": lev, "qty_step": step}
                    return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
                margin = steps * step * price / lev
            min_notional = float(instrument_filters.get("min_notional") or 0.0)
            if margin * lev < max(min_notional, 1e-9):
                result["reason"] = "RISK_SIZE_BELOW_EXCHANGE_MINIMUM"
                result["details"]["fixed_amount_ceiling"] = {
                    "user_margin_usdt": user_margin, "margin_cap_usdt": margin_cap, "leverage": lev,
                    "min_notional_usdt": min_notional}
                return rejected((result["reason"],), RiskRejectionFamily.SIZING.value)
            result["details"]["fixed_amount_ceiling"] = {
                "user_margin_usdt": user_margin, "margin_usdt": margin, "margin_cap_usdt": margin_cap,
                "leverage": lev, "notional_usdt": margin * lev, "stop_distance": stop_distance,
                "per_trade_risk_ceiling_pct": ceiling_pct, "shrunk": margin < user_margin,
                "configured_allocation_changed": False}
            kwargs["allocation_margin_usdt"] = margin
        if atr is None:
            from app.policy.policy_engine import calculate_atr

            try:
                atr = float(calculate_atr(klines, period=14)) if klines and len(klines) >= 15 else 0.0
            except Exception:
                atr = 0.0
        strategy_output = StrategyOutput(
            signal=Signal.BUY if long_side else Signal.SELL,
            confidence=min(1.0, max(0.0, float(plan.p_net_profitable))),
            suggested_stop_distance=stop_distance,
            take_profit_distance=(abs(target - price) / price) if target else None,
            reason="CATI_TRADE_PLAN", indicators={"atr": float(atr or 0.0)},
            meta={"signal_source": "cati_trade_plan", "trade_plan_id": plan.trade_plan_id,
                  "trade_plan_hash": plan.trade_plan_hash, "session_reason_code": None},
        )
        result["details"]["strategy_output"] = {
            "signal": strategy_output.signal.value, "confidence": strategy_output.confidence,
            "suggested_stop": stop_distance, "reason": "CATI_TRADE_PLAN", "meta": strategy_output.meta}
        observability["signal"] = strategy_output.signal.value
        observability["risk_evaluated"] = True

        risk_kwargs = {**kwargs, "run_id": plan.run_id, "cycle_id": plan.cycle_id, "user_id": plan.user_id,
                       "bot_instance_id": plan.bot_instance_id, "broker_account_id": plan.broker_account_id}
        result = self._evaluate_hard_risk(
            symbol=symbol, klines=klines, current_price=price, current_equity=current_equity,
            margin_used=margin_used, margin_available=margin_available, open_positions=open_positions,
            client=client, strategy_output=strategy_output, result=result, kwargs=risk_kwargs)

        if result["decision"] != "execute":
            code = result["details"].get("reason_code") or result.get("reason") or "HARD_RISK_REJECTED"
            if result["details"].get("layer_b", {}).get("size_zero_blocked") if isinstance(
                    result["details"].get("layer_b"), dict) else False:
                code = "SIZE_ZERO"
            return rejected((str(code),), trade_params=result.get("trade_params"))

        tp = result["trade_params"]
        resolved_stop = float(tp["stop_loss"])
        # CATI may be TIGHTENED by hard risk (Layer C clamp) but never widened past its invalidation.
        widened = resolved_stop < inv - 1e-9 * price if long_side else resolved_stop > inv + 1e-9 * price
        if widened:
            result["decision"] = "blocked"
            result["reason"] = "STOP_GEOMETRY_WIDENED"
            return rejected(("STOP_GEOMETRY_WIDENED",), RiskRejectionFamily.SIZING.value, trade_params=tp)
        tightened = abs(resolved_stop - inv) > 1e-9 * price
        if plan.setup_family in CATI_STRUCTURAL_FAMILIES:
            if tightened or target is None or abs(float(tp["take_profit"]) - target) > 1e-9 * price:
                result["reason"] = "FROZEN_GEOMETRY_CHANGED_BY_RISK"
                return rejected((result["reason"],), RiskRejectionFamily.SIZING.value, trade_params=tp)
        if residual and order_book is not None:
            # MARKET execution must not silently break the trade's economics:
            # walk the executable side of the book for the risk-sized quantity.
            from app.trading_intelligence.execution.entry_economics import depth_vwap, evaluate_entry_economics
            if order_book.get("unavailable"):
                result["reason"] = "CATI_ORDER_BOOK_UNAVAILABLE"
                return rejected((result["reason"],), RiskRejectionFamily.PREVALIDATION.value, trade_params=tp)
            levels = order_book["asks"] if long_side else order_book["bids"]
            fill = depth_vwap(levels, float(tp["quantity"]))
            if fill is None:
                result["reason"] = "CATI_ORDER_BOOK_DEPTH_INSUFFICIENT"
                return rejected((result["reason"],), RiskRejectionFamily.PREVALIDATION.value, trade_params=tp)
            depth = evaluate_entry_economics(
                side=plan.side, price=fill, reference=float(plan.entry_reference), stop=inv, target=target,
                min_reward_risk=self._min_reward_risk(), min_stop_fraction=self.system_limits.min_stop_loss_pct,
                max_stop_fraction=self.system_limits.max_stop_loss_pct, fee=cost_rates["fee"],
                half_spread=cost_rates["half_spread"], slippage=0.0,
                funding_buffer=cost_rates.get("funding_per_8h", 0.0) * 6)
            result["details"]["depth_execution"] = {**depth.evidence(), "expected_fill_price": fill,
                "expected_slippage_bps": abs(fill - price) / price * 10000}
            if not depth.valid:
                result["reason"] = "CATI_EXECUTION_ECONOMICS_DEPTH"
                return rejected((result["reason"], str(depth.reason)), RiskRejectionFamily.PREVALIDATION.value,
                                trade_params=tp)
        result["risk_decision"] = build_risk_decision(
            plan, approved=True, stage=RiskStage.PRE_EXECUTION.value, reason_codes=("APPROVED_FOR_EXECUTION",),
            decision_time=now_ms, runtime_session_id=runtime_session_id, trade_params=tp, allocation=alloc,
            stop_tightened=tightened,
            risk_budget=(tp.get("sizing_trace") or {}).get("max_risk_capital"),
            policy_versions=(("risk_profile", str(self.risk_profile.label)),))
        return result

    def _min_reward_risk(self) -> float:
        """The resolved policy's minimum reward/risk (configured setting when
        no EffectiveBotPolicy is bound)."""
        value = getattr(self.effective_policy, "min_risk_reward", None)
        if value is None:
            from app.core.config import settings
            value = settings.MIN_RISK_REWARD
        return float(value)

    def _pre_signal_gates(self, symbol: str, result: Dict[str, Any], kwargs: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Stop-loss cooldown and allowed-symbol gates -- shared by the V2 and
        CATI TradePlan paths. Returns the blocked result, or None to continue.
        Moved verbatim out of process_trading_opportunity."""
        # Step 0: Check Stop-Loss cooldowns
        now_ts = time.time()
        cooldown_exp = self._stop_loss_cooldowns.get(symbol, 0.0)
        if now_ts < cooldown_exp:
            result["decision"] = "blocked"
            result["reason"] = f"Symbol on post-stop-loss cooldown for {cooldown_exp - now_ts:.1f}s"
            self.record_decision(
                symbol=symbol,
                run_id=kwargs.get("run_id"),
                strategy_signal_json="{}",
                risk_gate_decision_json=json.dumps({
                    **result["details"]["observability"],
                    "reason_code": "STOP_LOSS_COOLDOWN",
                    "reason_detail": result["reason"],
                }),
                sizing_decision_json="{}",
                protection_decision_json="{}",
                final_action="blocked"
            )
            return result
        # Clean up expired cooldowns silently
        elif cooldown_exp > 0:
            del self._stop_loss_cooldowns[symbol]

        
        # Step 1: Check if symbol is allowed
        if symbol not in self.validated_config.allowed_symbols:
            result["decision"] = "blocked"
            result["reason"] = f"Symbol {symbol} not in allowed list"
            
            self.record_decision(
                symbol=symbol,
                run_id=kwargs.get("run_id"),
                strategy_signal_json="{}",
                risk_gate_decision_json=json.dumps({
                    **result["details"]["observability"],
                    "reason_code": "SYMBOL_NOT_ALLOWED",
                    "reason_detail": result["reason"],
                }),
                sizing_decision_json="{}",
                protection_decision_json="{}",
                final_action="blocked"
            )
            return result
        return None

    def _evaluate_hard_risk(
        self,
        *,
        symbol: str,
        klines: list,
        current_price: float,
        current_equity: float,
        margin_used: float,
        margin_available: float,
        open_positions: int,
        client,
        strategy_output: StrategyOutput,
        result: Dict[str, Any],
        kwargs: Dict[str, Any],
    ) -> Dict[str, Any]:
        """The ONE hard-risk / sizing pipeline, shared by the V2 strategy path
        (``process_trading_opportunity``) and the CATI TradePlan path
        (``process_trade_plan``): market conditions, broker health, daily
        activity fallback, Layer A pre-trade gating (daily loss, adaptive
        daily risk, drawdown, leverage, KYC/readiness ...), PolicyEngine
        sizing, Layer B sizing controls and Layer C protective-order
        validation. Moved verbatim out of process_trading_opportunity -- the
        V2 path's behaviour is unchanged.
        """
        # Step 3: Analyze market conditions
        ticker = kwargs.get("ticker", {})
        if ticker:
            market_conditions = self.market_analyzer.analyze_from_exchange_data(
                symbol=symbol,
                ticker=ticker,
                klines=klines,
                atr=strategy_output.indicators.get("atr", 0) if strategy_output.indicators else 0
            )
        else:
            market_conditions = None
        
        # Step 4: Check broker health
        if client:
            broker_health = self.broker_monitor.check_health(self.broker_id, client)
        else:
            broker_health = None
        
        # Check daily activity fallback BEFORE Layer A
        fallback_status = self.safety.check_daily_activity_fallback(self.config_id)
        is_fallback_mode = fallback_status["should_activate"]
        is_fallback_trade = False  # Will be set to True if fallback allows trade
        
        if is_fallback_mode:
            logger.info(
                f"⚠️ DAILY ACTIVITY FALLBACK ACTIVE: {fallback_status['reason']} "
                "(entry quality was decided upstream by AdaptiveEntryThresholdEngine)"
            )
        
        # Step 5: LAYER A - Pre-trade gating
        leverage = kwargs.get("resolved_leverage") or self.validated_config.requested_leverage.get(symbol, 10.0)
        
        # Cap leverage for fallback trades
        if is_fallback_mode:
            original_leverage = leverage
            leverage = min(leverage, self.safety.config.fallback_max_leverage)
            if leverage < original_leverage:
                logger.info(
                    f"Fallback mode: Leverage capped from {original_leverage}× to {leverage}×"
                )
        
        gate_decision = self.safety.check_pre_trade(
            config_id=self.config_id,
            symbol=symbol,
            confidence=strategy_output.confidence,
            leverage=leverage,
            current_equity=current_equity,
            open_positions=open_positions,
            market_conditions=market_conditions,
            broker_health=broker_health,
            user_kyc_approved=bool(kwargs.get("user_kyc_approved", False)),
            live_readiness_approved=bool(kwargs.get("live_readiness_approved", False)),
            # The explicit states behind the booleans (NOT_REQUIRED,
            # UNAVAILABLE, NOT_MET, ...), so a block says which one it was.
            kyc_status=kwargs.get("kyc_status"),
            live_readiness_status=kwargs.get("live_readiness_status"),
            is_live_mode=not self.validated_config.paper_mode,
            is_fallback_mode=is_fallback_mode,
            strategy_name=self.strategy_id,
            signal=str(strategy_output.signal),
            confidence_already_approved=True,
        )
        
        if not gate_decision.allowed:
            result["decision"] = "blocked"
            result["reason"] = f"Layer A: {gate_decision.message}"
            result["details"]["layer_a"] = gate_decision.details
            result["details"]["reason_code"] = getattr(gate_decision.block_reason, "value", str(gate_decision.block_reason))
            result["details"]["observability"].update(
                risk_evaluated=True, risk_allowed=False
            )
            if is_fallback_mode:
                result["details"]["fallback_attempted"] = True
                result["details"]["fallback_status"] = fallback_status
            
            self.record_decision(
                symbol=symbol,
                run_id=kwargs.get("run_id"),
                strategy_signal_json=json.dumps(result["details"].get("strategy_output", {})),
                risk_gate_decision_json=json.dumps({
                    **result["details"]["observability"],
                    "reason_code": getattr(gate_decision.block_reason, "value", str(gate_decision.block_reason)),
                    "reason_detail": gate_decision.message,
                    "gate_details": gate_decision.details,
                }),
                sizing_decision_json="{}",
                protection_decision_json="{}",
                final_action="blocked"
            )
            return result
        
        # If we passed Layer A in fallback mode, mark this as a fallback trade
        if is_fallback_mode:
            is_fallback_trade = True
            result["details"]["layer_a"] = "✅ All gates passed (FALLBACK MODE ACTIVE)"
            result["details"]["fallback_status"] = fallback_status
        else:
            result["details"]["layer_a"] = "✅ All gates passed"
        
        # ── Step 6: Delegate Sizing to PolicyEngine ────────────────────────
        # PolicyEngine handles ATR-based sizing, % risk, max compound risk, and notional clamping.
        effective_equity = current_equity * self.validated_config.capital_allocation_pct

        risk_limit_pct = self.config_validator.get_risk_per_trade_limit(
            self.validated_config.risk_level
        ) * 100.0

        stop_distance = max(0.0, float(strategy_output.suggested_stop_distance or 0.0))
        tp_distance = strategy_output.take_profit_distance or stop_distance * 2.2
        if strategy_output.signal == Signal.SELL:
            policy_stop = current_price * (1.0 + stop_distance)
            policy_take_profit = current_price * (1.0 - tp_distance)
        else:
            policy_stop = current_price * (1.0 - stop_distance)
            policy_take_profit = current_price * (1.0 + tp_distance)

        ctx = PolicyContext(
            symbol=symbol,
            signal=strategy_output.signal.value,
            confidence=strategy_output.confidence,
            user_id=str(kwargs.get("user_id") or ""),
            position="NONE",  # Orchestrator calculates new open
            entry_price=current_price,
            atr=strategy_output.indicators.get("atr", 0.0) if strategy_output.indicators else 0.0,
            equity=effective_equity,
            margin_available=margin_available,
            margin_used=margin_used,
            open_positions_count=open_positions,
            total_exposure=kwargs.get("total_exposure", 0.0),
            leverage=leverage,
            risk_level=self.validated_config.risk_level,
            account_risk_pct=risk_limit_pct,
            max_leverage=self._get_max_leverage_for_symbols(),
            min_notional=5.0,
            max_notional=effective_equity * self._get_max_leverage_for_symbols(),
            # A risk-based deployment's sized margin, or a percentage allocation's resolved margin,
            # enters here as THIS trade's fixed margin.
            trade_amount_mode="fixed" if (kwargs.get("risk_based_sizing") is not None or
                                          kwargs.get("allocation_margin_usdt") is not None or
                                          (self.validated_config.use_fixed_size and self.validated_config.fixed_size_usdt)) else "atr_risk",
            trade_amount_value=(float(kwargs["risk_based_sizing"].margin_usdt) if kwargs.get("risk_based_sizing") is not None
                                else float(kwargs["allocation_margin_usdt"]) if kwargs.get("allocation_margin_usdt") is not None
                                else (self.validated_config.fixed_size_usdt if self.validated_config.use_fixed_size else 0.0)),
            execution_mode="live" if not self.validated_config.paper_mode else "paper",
            confidence_already_approved=True,
            now_ms=int(time.time() * 1000),
            # Set un-tracked gates to infinity (SafetyEngine Layer A handled these)
            daily_realized_pnl=float(kwargs.get("daily_realized_pnl", 0.0)),
            daily_trade_count=int(kwargs.get("daily_trade_count", 0)),
            adaptive_daily_risk=kwargs.get("adaptive_daily_risk"),
            kill_switch=bool(kwargs.get("kill_switch", False)),
            consecutive_losses=int(kwargs.get("consecutive_losses", 0)),
            consec_loss_cooldown_until_ms=int(kwargs.get("consec_loss_cooldown_until_ms", 0)),
            consec_loss_day_paused=bool(kwargs.get("consec_loss_day_paused", False)),
            min_stop_atr_multiplier=float(kwargs.get("min_stop_atr_multiplier", 0.5)),
            max_daily_loss=float(kwargs.get("max_daily_loss", effective_equity)),
            max_daily_trades=kwargs.get("max_daily_trades"),
            daily_trade_cap_enabled=bool(kwargs.get("daily_trade_cap_enabled", False)),
            hard_runaway_daily_entry_limit=int(kwargs.get(
                "hard_runaway_daily_entry_limit",
                getattr(
                    getattr(self, "system_limits", None),
                    "max_trades_per_day",
                    SystemLimits().max_trades_per_day,
                ),
            )),
            max_open_positions=int(kwargs.get("max_open_positions", self.validated_config.max_open_positions)),
            weekly_drawdown_pct=float(kwargs.get("weekly_drawdown_pct", 0.0)),
            monthly_drawdown_pct=float(kwargs.get("monthly_drawdown_pct", 0.0)),
            max_weekly_drawdown_pct=float(kwargs.get("max_weekly_drawdown_pct", 0.0)),
            max_monthly_drawdown_pct=float(kwargs.get("max_monthly_drawdown_pct", 0.0)),
            min_risk_reward=float(kwargs.get("min_risk_reward", 0.0)),
            stop_loss_price=policy_stop,
            take_profit_price=policy_take_profit,
        )

        decision = self.policy_engine.evaluate(ctx)

        if not decision.allowed:
            result["decision"] = "blocked"
            result["reason"] = f"PolicyEngine Sizing Blocked: {decision.reason}"
            result["details"]["reason_code"] = getattr(decision.reason_code, "value", str(decision.reason_code))
            result["details"]["observability"].update(
                risk_evaluated=True,
                risk_allowed=True,
                sizing_evaluated=True,
            )
            self.record_decision(
                symbol=symbol, run_id=kwargs.get("run_id"),
                strategy_signal_json=json.dumps(result["details"].get("strategy_output", {})),
                risk_gate_decision_json=json.dumps(result["details"]["observability"]),
                sizing_decision_json=json.dumps({
                    "sizing_evaluated": True,
                    "allowed": False,
                    "reason_code": getattr(decision.reason_code, "value", str(decision.reason_code)),
                    "reason_detail": decision.reason,
                }),
                protection_decision_json="{}",
                final_action="blocked"
            )
            return result

        base_size = decision.quantity
        target_notional_usdt = decision.notional

        logger.info(
            f"Policy Sizing [{symbol}]: equity={effective_equity:.2f}, "
            f"target_notional={target_notional_usdt:.2f} USDT, "
            f"price={current_price:.6f}, base_size={base_size:.4f} units "
            f"(Method: {decision.details.get('sizing_method', 'unknown')})"
        )

        
        # Step 7: LAYER B - Sizing controls
        total_exposure = kwargs.get("total_exposure", 0)
        
        from app.risk.sizing_engine import SizingResult
        
        # Reconstruct a generic SizingResult to fulfill SafetyEngine's Layer B signature
        # Crucially, pass through decision.details so Layer B can see strict fixed sizing metadata.
        sizing_result = SizingResult(
            allowed=True,
            reason="policy_approved",
            quantity=decision.quantity,
            notional=decision.notional,
            required_leverage=leverage,
            effective_risk_pct=0.0,
            margin_utilization_pct=0.0,
            details=decision.details
        )
        
        size_decision = self.safety.calculate_safe_size(
            config_id=self.config_id,
            symbol=symbol,
            sizing_result=sizing_result,
            entry_price=current_price,
            current_equity=current_equity,
            margin_used=margin_used,
            margin_available=margin_available,
            leverage=leverage,
            atr=strategy_output.indicators.get("atr") if strategy_output.indicators else None,
            total_notional_exposure=total_exposure,
            is_fallback_trade=is_fallback_trade
        )
        
        if not size_decision.allowed:
            result["decision"] = "blocked"
            result["reason"] = f"Layer B: {size_decision.message}"
            result["details"]["reason_code"] = getattr(size_decision.block_reason, "value", str(size_decision.block_reason))
            result["details"]["layer_b"] = size_decision.details
            result["details"]["observability"].update(
                risk_evaluated=True, risk_allowed=True, sizing_evaluated=True
            )
            
            self.record_decision(
                symbol=symbol,
                run_id=kwargs.get("run_id"),
                strategy_signal_json=json.dumps(result["details"].get("strategy_output", {})),
                risk_gate_decision_json=json.dumps(result["details"]["observability"]),
                sizing_decision_json=json.dumps(size_decision.details),
                protection_decision_json="{}",
                final_action="blocked"
            )
            return result
        
        final_size = size_decision.adjusted_size
        result["details"]["layer_b"] = {
            "base_size": base_size,
            "final_size": final_size,
            "reduction_pct": size_decision.size_reduction_pct,
            "adjustments": size_decision.details.get("reductions", [])
        }
        
        # Step 8: LAYER C - Protective orders validation
        stop_loss_price = current_price * (1 - strategy_output.suggested_stop_distance)
        if strategy_output.signal == Signal.SELL:
            stop_loss_price = current_price * (1 + strategy_output.suggested_stop_distance)
        
        protection_decision = self.safety.validate_protective_orders(
            symbol=symbol,
            entry_price=current_price,
            stop_loss_price=stop_loss_price,
            leverage=leverage,
            position_size=final_size
        )
        
        if not protection_decision.allowed:
            result["decision"] = "blocked"
            result["reason"] = f"Layer C: {protection_decision.message}"
            result["details"]["reason_code"] = getattr(protection_decision.block_reason, "value", str(protection_decision.block_reason))
            result["details"]["layer_c"] = protection_decision.details
            result["details"]["observability"].update(
                risk_evaluated=True, risk_allowed=True, sizing_evaluated=True
            )
            
            self.record_decision(
                symbol=symbol,
                run_id=kwargs.get("run_id"),
                strategy_signal_json=json.dumps(result["details"].get("strategy_output", {})),
                risk_gate_decision_json=json.dumps(result["details"]["observability"]),
                sizing_decision_json=json.dumps(result["details"].get("layer_b", {})),
                protection_decision_json=json.dumps(protection_decision.details),
                final_action="blocked"
            )
            return result
        
        # ✅ Handle Clamping from Layer C
        final_stop_distance_pct = strategy_output.suggested_stop_distance
        if protection_decision.details and protection_decision.details.get("clamped"):
            final_stop_distance_pct = protection_decision.details.get("stop_distance_pct")
            result["details"]["layer_c"] = f"⚠️ Risk Clamped: {protection_decision.message}"
        else:
            result["details"]["layer_c"] = "✅ Protective orders validated"
        
        # Recalculate prices with verified/clamped distance
        if strategy_output.signal == Signal.SELL:
             stop_loss_price = current_price * (1 + final_stop_distance_pct)
        else: # BUY
             stop_loss_price = current_price * (1 - final_stop_distance_pct)
             
        # Recalculate TP if it relies on SL distance
        tp_distance = strategy_output.take_profit_distance or (final_stop_distance_pct * 2.0)
        
        if strategy_output.signal == Signal.SELL:
            take_profit_price = current_price * (1 - tp_distance)
        else:
            take_profit_price = current_price * (1 + tp_distance)
        
        # Stage 3A: Apply adaptive_size_multiplier AFTER all safety layers pass.
        # Disabled — strict user sizing mode (Option A).
        # The user's allocation value is authoritative. Adaptive multipliers (loss streak,
        # drawdown penalties) must not reduce it. Kept for future re-activation.
        _adaptive_mult    = float(kwargs.get("adaptive_size_multiplier", 1.0))
        _policy_base_size = final_size   # quantity approved by all safety layers
        _adaptive_applied = False
        # DISABLED (Option A): if 0.0 < _adaptive_mult < 1.0:
        #     final_size        = _policy_base_size * _adaptive_mult
        #     _adaptive_applied = True
        #     logger.info(
        #         "[Stage3A] %s: adaptive_size_multiplier=%.3f qty %.6f → %.6f",
        #         symbol, _adaptive_mult, _policy_base_size, final_size,
        #     )
        if _adaptive_applied:
            pass  # unreachable; preserved for structural symmetry

        # Retrieve sizing trace fields from policy decision for the audit record
        _layer_b_details = result["details"].get("layer_b", {})
        _pe_details      = decision.details  # PolicyDecision.details (set by policy engine)
        _alloc_mode      = _pe_details.get("allocation_mode", ctx.trade_amount_mode)
        _base_margin     = _pe_details.get("base_margin")      # user's stated fixed margin (if fixed mode)
        _final_margin    = _pe_details.get("final_margin")     # final user margin (strict fixed mode)
        _cap_reason      = _pe_details.get("cap_reason")       # None = no cap fired
        _cap_applied     = _pe_details.get("cap_applied", False)
        _risk_warning    = _pe_details.get("risk_warning", False)
        _base_notional_usdt = _pe_details.get("base_notional_usdt")
        _final_notional_usdt = _pe_details.get("final_notional_usdt", target_notional_usdt)
        _base_qty_before_cap = _pe_details.get("base_qty")
        _stop_distance_pct = _pe_details.get("stop_distance_pct")
        _max_risk_capital = _pe_details.get("max_risk_capital")
        _sizing_method = _pe_details.get("sizing_method")
        _admin_sizing_message = _pe_details.get("admin_message")

        # All layers passed - but check final size before execution
        if final_size <= 0:
            result["decision"] = "blocked"
            result["reason"]   = "final_size is 0.0 (post-adaptive calculation)"
            _layer_b_details["size_zero_blocked"] = True
            _layer_b_details["final_size"] = 0.0
            from app.policy.policy_engine import ReasonCode
            result["details"]["layer_b"]["reason_code"] = ReasonCode.SIZE_ZERO
        else:
            result["decision"] = "execute"
            # Protective-order validation is the final safety detail, not the
            # canonical reason for an approved entry. Keeping its free-form
            # message here caused APPROVED records to carry "Protective orders
            # validated" as their primary reason and broke replay/production
            # reason parity.
            result["reason"] = "APPROVED_FOR_EXECUTION"
        result["details"]["observability"].update(
            risk_evaluated=True,
            risk_allowed=True,
            sizing_evaluated=True,
        )
        # Compute sizing trace fields for audit/UI
        _base_margin_usdt  = _base_margin   # user's stated margin (fixed mode), or None for atr_risk
        _final_margin_usdt = _final_margin  # strict fixed margin, or None if not fixed
        # Under Option A the adaptive multiplier is disabled; size_changed reflects
        # any remaining change from ATR cap or Layer B affordability rejection.
        _size_changed      = bool(_cap_applied) or (round(final_size, 8) != round(_policy_base_size, 8))
        _size_change_reason: str | None = None
        if _size_changed:
            if _cap_applied:
                _size_change_reason = f"atr_safety_cap: base={_base_margin_usdt:.4f} capped={_final_margin_usdt:.4f}"
            else:
                _size_change_reason = "layer_b_adjustment"

        result["trade_params"] = {
            "symbol":           symbol,
            "side":             "BUY" if strategy_output.signal == Signal.BUY else "SELL",
            "quantity":         final_size,
            "entry_price":      current_price,
            "stop_loss":        stop_loss_price,
            "take_profit":      take_profit_price,
            "leverage":         leverage,
            "is_fallback_trade": is_fallback_trade,
            # Sizing audit trace — satisfies product contract visibility requirement
            "sizing_trace": {
                "allocation_type":        _pe_details.get("allocation_type") or _alloc_mode,
                "allocation_mode":        _alloc_mode,
                "sizing_method":          _sizing_method,
                "user_fixed_margin_usdt": _pe_details.get("user_fixed_margin_usdt"),
                "base_size":              round(_policy_base_size, 8),  # post-safety-layers, pre-adaptive
                "adaptive_multiplier":    round(_adaptive_mult, 6),     # recorded but not applied (Option A)
                "adaptive_applied":       _adaptive_applied,            # always False under Option A
                "final_size":             round(final_size, 8),
                "base_margin_usdt":       _base_margin_usdt,   # user's stated margin (fixed mode only)
                "final_margin_usdt":      _final_margin_usdt,  # strict fixed margin (fixed mode only)
                "capped_margin_usdt":     _final_margin_usdt,  # alias kept for backward compat
                "base_notional_usdt":      _base_notional_usdt,
                "final_notional_usdt":     _final_notional_usdt,
                "base_qty_before_cap":     _base_qty_before_cap,
                "calculated_qty":          _pe_details.get("calculated_qty"),
                "rounded_qty":             _pe_details.get("rounded_qty"),
                "final_qty":               round(final_size, 8),
                "entry_price":             _pe_details.get("entry_price"),
                "leverage":                leverage,
                "cap_applied":            _cap_applied,
                "cap_reason":             _cap_reason,
                "account_risk_pct":        _pe_details.get("account_risk_pct"),
                "stop_distance_pct":       _stop_distance_pct,
                "theoretical_risk_usdt":   _pe_details.get("theoretical_risk_usdt"),
                "theoretical_risk_pct":    _pe_details.get("theoretical_risk_pct"),
                "risk_warning":            _risk_warning,
                "max_risk_capital":        _max_risk_capital,
                "risk_level":              _pe_details.get("risk_level"),
                "risk_level_label":        _pe_details.get("risk_level_label"),
                "notional_cap_usdt":       _pe_details.get("notional_cap_usdt"),
                "margin_cap_usdt":         _pe_details.get("margin_cap_usdt"),
                "atr_cap_margin_usdt":     _pe_details.get("atr_cap_margin_usdt"),
                "admin_message":           _admin_sizing_message,
                "size_changed":           _size_changed,
                "size_change_reason":     _size_change_reason,
                "min_notional":           ctx.min_notional,
            },
        }
        
        # Log decision
        run_id = kwargs.get("run_id")
        self.record_decision(
            symbol=symbol,
            run_id=run_id,
            strategy_signal_json=json.dumps(result["details"].get("strategy_output", {})),
            risk_gate_decision_json=json.dumps(result["details"]["observability"]),
            sizing_decision_json=json.dumps(result["details"].get("layer_b", {})),
            protection_decision_json=json.dumps(result["details"].get("layer_c", {})),
            final_action=result["decision"],
            execution_result_json=None # Will be updated after execution if async, but here we just log the INTENT
        )
        # ── [ORCH_DECISION] Single-line decision summary per symbol per cycle ─────────
        # This is the authoritative final decision log for this symbol.  After PASSED_LAYER_A
        # there are 13+ more gates; this log shows what happened to each one.
        # Grep for [ORCH_DECISION] to see why PASSED_LAYER_A symbols did or did not open.
        logger.info(
            "[ORCH_DECISION] symbol=%s decision=%s reason=%s",
            symbol,
            result["decision"].upper(),
            result.get("reason", ""),
        )

        return result
    
    def record_trade_execution(
        self,
        symbol: str,
        success: bool,
        expected_price: float,
        executed_price: Optional[float] = None,
        error_message: Optional[str] = None,
        is_fallback_trade: bool = False,
        action: str = "OPEN" # Add action parameter for stop-loss detection
    ):
        """
        Record trade execution result for Layer D monitoring.
        
        Call this after attempting to execute a trade.
        """
        # Set cooldown if this was a Stop Loss hit
        if success and action == "HIT_STOP":
            self._stop_loss_cooldowns[symbol] = time.time() + self._cooldown_duration_sec
            logger.info(f"🛑 [COOLDOWN] Symbol {symbol} hit stop-loss. Entries blocked for {self._cooldown_duration_sec}s.")

        # Layer D: Post-trade monitoring
        regime = self._current_regimes.get(symbol)
        self.safety.record_order_result(
            config_id=self.config_id,
            symbol=symbol,
            success=success,
            error_message=error_message,
            regime=regime
        )
        
        if success and executed_price:
            # Record slippage
            self.safety.record_slippage(
                config_id=self.config_id,
                symbol=symbol,
                expected_price=expected_price,
                executed_price=executed_price
            )
            
            # Increment trade counter
            self.safety.increment_trade_count(self.config_id)
            
            # Update daily activity tracking timestamp
            self.safety.update_trade_timestamp(
                config_id=self.config_id,
                is_fallback_trade=is_fallback_trade
            )
        
        if not success:
            # Record broker error
            self.broker_monitor.record_error(self.broker_id, error_message or "Unknown error")
    
    
    def record_decision(
        self,
        symbol: str,
        run_id: str,
        strategy_signal_json: str,
        risk_gate_decision_json: str,
        sizing_decision_json: str,
        protection_decision_json: str,
        final_action: str,
        execution_result_json: Optional[str] = None
    ):
        """
        Record the entire decision pipeline to the audit log.
        """
        created_at = utc_now_iso()
        log_id = f"audit_{uuid.uuid4().hex[:12]}"
        
        with self.db.connect() as conn:
            conn.execute(
                """
                INSERT INTO decision_logs (
                    id, config_id, run_id, symbol, 
                    strategy_signal_json, risk_gate_decision_json, 
                    sizing_decision_json, protection_decision_json, 
                    final_action, execution_result_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    log_id, self.config_id, run_id, symbol,
                    strategy_signal_json, risk_gate_decision_json,
                    sizing_decision_json, protection_decision_json,
                    final_action, execution_result_json, created_at
                )
            )




def _is_signature_rejection(exc: TypeError, func: Any) -> bool:
    """True only when this TypeError is Python rejecting the call signature.

    A TypeError raised *inside* a strategy body looks identical to one raised by
    the interpreter when a function does not accept the arguments given. Telling
    them apart matters: retrying without kwargs is a legitimate fallback for the
    first case and a silent change of policy inputs in the second.

    The check is deliberately conservative -- it inspects the signature rather
    than pattern-matching the message, and returns False when it cannot tell.
    """
    import inspect

    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):  # pragma: no cover - builtins/C functions
        return False

    accepts_kwargs = any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    if accepts_kwargs:
        # It declared **kwargs, so it accepted whatever we passed. Any TypeError
        # came from its body.
        return False

    # No **kwargs: the interpreter itself may have rejected the call. Confirm the
    # error names this function rather than something deeper in the stack.
    name = getattr(func, "__name__", "")
    return bool(name) and name in str(exc)


class LegacyStrategyAdapter(BaseStrategy):
    """
    Adapts a System 1 Legacy Strategy (get_signal) to System 2 BaseStrategy (analyze).
    """
    def __init__(self, legacy_instance):
        self.legacy = legacy_instance
        super().__init__(
            strategy_id=getattr(legacy_instance, "name", "legacy"),
            family=StrategyFamily.TREND_FOLLOWING, # Default assumption
            name=getattr(legacy_instance, "name", "Legacy Strategy"),
            description=getattr(legacy_instance, "description", "Adapted legacy strategy")
        )

    def analyze(self, symbol: str, klines: list, current_price: float, **kwargs) -> StrategyOutput:
        # Call legacy get_signal
        # Note: Legacy strategies typically use their own internal client/data fetching.
        # Using passed 'klines' is not supported by legacy .get_signal() interface.
        try:
            try:
                result = self.legacy.get_signal(symbol, **kwargs)
            except TypeError as exc:
                # This fallback exists for a legacy signature that cannot accept
                # kwargs. It must NOT swallow a TypeError raised from *inside* a
                # strategy that accepted them: re-running with no kwargs is a
                # different evaluation against different policy inputs -- it
                # loses market_type, so a CRYPTO symbol stops qualifying for the
                # 24/7 session bypass and is recorded as SESSION_BLOCKED when the
                # real outcome was something else entirely. It also re-executes
                # every expert a second time.
                if not _is_signature_rejection(exc, self.legacy.get_signal):
                    logger.error(
                        "[STRATEGY] %s: get_signal raised TypeError from inside the "
                        "strategy; NOT retrying without kwargs: %s",
                        symbol, exc,
                    )
                    raise
                logger.warning(
                    "[STRATEGY] %s: legacy get_signal does not accept kwargs; "
                    "retrying without them", symbol,
                )
                result = self.legacy.get_signal(symbol)
            
            # Map System 1 Signal enum/string to System 2 Signal enum
            sig_val = result.signal
            final_signal = Signal.HOLD
            
            # Handle String or Enum
            if hasattr(sig_val, "name"):
                sig_name = sig_val.name.upper()
            else:
                sig_name = str(sig_val).upper()
                
            if sig_name == "BUY":
                final_signal = Signal.BUY
            elif sig_name == "SELL":
                final_signal = Signal.SELL
                
            # Dynamic stop distance using ATR
            stop_dist = 0.0
            atr_val = 0.0
            
            if klines and len(klines) >= 14:
                from app.policy.policy_engine import calculate_atr
                atr_val = calculate_atr(klines, period=14)
                if atr_val > 0 and current_price > 0:
                    stop_dist = (atr_val * 2.0) / current_price
            
            # Legacy strategies MUST have a valid stop distance to be traded
            if final_signal != Signal.HOLD and stop_dist <= 0:
                return StrategyOutput(
                    signal=Signal.HOLD,
                    confidence=0.0,
                    suggested_stop_distance=0.01,  # Pydantic requires >0
                    riskiness=0.5,
                    reason="legacy_no_atr",
                    indicators={"atr": 0.0}
                )
            
            return StrategyOutput(
                signal=final_signal,
                confidence=float(getattr(result, "confidence", 0.0)),
                suggested_stop_distance=stop_dist,
                riskiness=0.5, # Default medium risk
                reason=getattr(result, "reason", "Legacy signal"),
                indicators={"atr": atr_val} if atr_val > 0 else {},
                meta=getattr(result, "meta", None)
            )
        except Exception as e:
            logger.error(f"Legacy strategy adaptation failed: {e}")
            return StrategyOutput(
                signal=Signal.HOLD,
                confidence=0.0,
                suggested_stop_distance=0.01,
                reason=f"Adapter Error: {e}"
            )


# =============================================================================
# USAGE EXAMPLE
# =============================================================================

if __name__ == "__main__":
    print("Complete Trading System Integration Example")
    print("=" * 60)
    
    # Step 1: User creates configuration
    user_config = UserConfigurableLimits(
        risk_level=RiskLevel.MEDIUM,
        max_daily_loss_pct=0.05,
        max_trades_per_day=50,
        max_open_positions=5,
        default_stop_loss_pct=0.02,
        requested_leverage={"BTCUSDT": 10, "ETHUSDT": 8},
        allowed_symbols=["BTCUSDT", "ETHUSDT"],
        paper_mode=True
    )
    
    # Step 2: Create orchestrator (validates config automatically)
    orchestrator = TradingOrchestrator(
        config_id="config_123",
        user_config=user_config,
        strategy_id="ma_cross_v1",
        broker_id="binance_futures"
    )
    
    print("\n✅ System initialized with validated configuration")
    print(f"   Risk Level: {orchestrator.validated_config.risk_level.value}")
    print(f"   Max Daily Loss: {orchestrator.validated_config.max_daily_loss_pct:.1%}")
    print(f"   Max Positions: {orchestrator.validated_config.max_open_positions}")
    print(f"   Allowed Symbols: {', '.join(orchestrator.validated_config.allowed_symbols)}")
    
    # Display any clamping warnings
    if orchestrator.config_warnings:
        print("\n⚠️  Configuration was clamped:")
        for warning in orchestrator.config_warnings:
            print(f"   - {warning}")
    
    print("\n" + "="*60)
    print("Ready to process trading opportunities!")
    print("Each opportunity will go through:")
    print("  1. Strategy Analysis (required outputs)")
    print("  2. Layer A: Pre-trade gating (7 gates)")
    print("  3. Layer B: Sizing controls (3 controls)")
    print("  4. Layer C: Protective orders validation")
    print("  5. Layer D: Post-trade monitoring")
