import fs from 'fs';
import path from 'path';
import { roundDownToTick } from '../utils/priceUtils';
import {
  Signal,
  OrderRequest,
  OrderRecord,
  PositionSnapshot,
  BotParams,
  ExposureLimits,
  BotLifecycleState,
  MarketDataState,
  ExposureReservation,
  PROTECTIVE_SELL_SIGNALS
} from '../types/trading';

const RESERVATION_FILE = path.join(process.cwd(), 'data', 'exposure_reservations.json');

export interface RiskEvaluationResult {
  approved: boolean;
  orderRequest?: OrderRequest;
  rejectionReason?: string;
  calculatedBudgetUsd?: number;
  calculatedVolume?: number;
}

export class GlobalRiskGovernor {
  private params: BotParams;
  private reservations: Map<string, ExposureReservation> = new Map();
  public reservedBuyExposureUsd = 0;

  // Daily Loss Limit / Circuit Breaker
  private dailyRealizedLossUsd = 0;
  private dailyLossResetDate: string = '';
  public circuitBreakerTriggered = false;

  constructor(params: BotParams) {
    this.params = params;
    this.loadReservations();
    this.dailyLossResetDate = this.getTodayKST();
  }

  private getTodayKST(): string {
    const kst = new Date(Date.now() + 9 * 60 * 60 * 1000);
    return kst.toISOString().slice(0, 10);
  }

  /**
   * Records a realized loss for daily tracking. Call this from ATREngine on every losing trade.
   * Positive value = loss amount (absolute), negative values are ignored (profits).
   */
  public recordDailyLoss(lossAmountUsd: number, totalCapitalUsd: number): { circuitBroken: boolean } {
    // Auto-reset at day boundary (KST)
    const today = this.getTodayKST();
    if (today !== this.dailyLossResetDate) {
      this.dailyRealizedLossUsd = 0;
      this.dailyLossResetDate = today;
      this.circuitBreakerTriggered = false;
      console.log(`[GlobalRiskGovernor] 📅 Daily loss counter reset for ${today}`);
    }

    if (lossAmountUsd <= 0) return { circuitBroken: false };

    this.dailyRealizedLossUsd += lossAmountUsd;
    const maxLossPercent = this.params.dailyMaxLossPercent || 5;
    const maxLossUsd = totalCapitalUsd * (maxLossPercent / 100);

    console.log(`[GlobalRiskGovernor] 📉 Daily realized loss: $${Math.round(this.dailyRealizedLossUsd).toLocaleString()} / $${Math.round(maxLossUsd).toLocaleString()} (${maxLossPercent}% limit)`);

    if (this.dailyRealizedLossUsd >= maxLossUsd) {
      this.circuitBreakerTriggered = true;
      console.error(`[GlobalRiskGovernor] 🚨 CIRCUIT BREAKER TRIGGERED! Daily loss $${Math.round(this.dailyRealizedLossUsd).toLocaleString()} exceeds ${maxLossPercent}% limit ($${Math.round(maxLossUsd).toLocaleString()})`);
      return { circuitBroken: true };
    }
    return { circuitBroken: false };
  }

  public getDailyLossStatus(): { dailyLossUsd: number; circuitBroken: boolean } {
    return { dailyLossUsd: this.dailyRealizedLossUsd, circuitBroken: this.circuitBreakerTriggered };
  }

  public setParams(newParams: BotParams) {
    this.params = newParams;
  }

  /**
   * Calculates Global Exposure & Capital Limits with Atomic Pending Buy Reservations
   */
  public calculateExposureLimits(
    actualUsdBalance: number,
    realCoinQuantity: number,
    currentPrice: number,
    externalPendingExposureUsd = 0
  ): ExposureLimits {
    const coinValueUsd = realCoinQuantity * currentPrice;
    const totalCapitalUsd = actualUsdBalance + coinValueUsd;
    const maxExposureRatio = (this.params.maxExposurePercent || 85) / 100;
    const maxPositionAmountUsd = totalCapitalUsd * maxExposureRatio;
    const currentExposureUsd = coinValueUsd;

    const totalPendingExposureUsd = this.reservedBuyExposureUsd + externalPendingExposureUsd;
    const remainingAllowableExposureUsd = Math.max(
      0,
      maxPositionAmountUsd - (currentExposureUsd + totalPendingExposureUsd)
    );

    return {
      totalCapitalUsd,
      maxExposureRatio,
      maxPositionAmountUsd,
      currentExposureUsd,
      pendingExposureUsd: totalPendingExposureUsd,
      remainingAllowableExposureUsd
    };
  }

  /**
   * Atomically reserve buying exposure prior to submitting an order.
   */
  public reserveExposure(clientOrderId: string, amountUsd: number): boolean {
    const reservation: ExposureReservation = {
      id: `RES_${Date.now()}_${Math.random().toString(36).substring(7)}`,
      clientOrderId,
      amountUsd,
      createdAt: Date.now(),
      status: 'RESERVED'
    };
    this.reservations.set(clientOrderId, reservation);
    this.recalculateReservedExposure();
    this.saveReservations();
    console.log(`[GlobalRiskGovernor] 🔒 Atomically RESERVED $${Math.round(amountUsd).toLocaleString()} for ${clientOrderId}. Total Reserved: $${Math.round(this.reservedBuyExposureUsd).toLocaleString()}`);
    return true;
  }

  /**
   * Commit reservation upon successful fill (now becomes real coin exposure).
   */
  public commitExposure(clientOrderId: string) {
    const res = this.reservations.get(clientOrderId);
    if (res && res.status === 'RESERVED') {
      res.status = 'COMMITTED';
      this.recalculateReservedExposure();
      this.saveReservations();
      console.log(`[GlobalRiskGovernor] ✅ COMMITTED reservation for ${clientOrderId}`);
    }
  }

  /**
   * Release reservation upon order rejection, timeout failure, or cancellation.
   */
  public releaseExposure(clientOrderId: string) {
    const res = this.reservations.get(clientOrderId);
    if (res && res.status === 'RESERVED') {
      res.status = 'RELEASED';
      this.recalculateReservedExposure();
      this.saveReservations();
      console.log(`[GlobalRiskGovernor] 🔓 RELEASED reservation for ${clientOrderId}`);
    }
  }

  private recalculateReservedExposure() {
    let total = 0;
    for (const res of this.reservations.values()) {
      if (res.status === 'RESERVED') {
        total += res.amountUsd;
      }
    }
    this.reservedBuyExposureUsd = total;
  }

  /**
   * Evaluates a Signal against Global Risk rules before any order is submitted.
   * Allows protective SELL orders (ABSOLUTE_STOP, TRAILING_STOP, PARTIAL_CUT, EMERGENCY_CUT, EMERGENCY_FULL)
   * even when pending BUY orders exist, while strictly blocking duplicate protective sells of the same type.
   */
  public evaluateSignal(
    signal: Signal,
    botState: BotLifecycleState,
    marketState: MarketDataState,
    actualUsdBalance: number,
    position: PositionSnapshot,
    currentPrice: number,
    pendingOrdersInput: number | OrderRecord[] = 0,
    pendingOrdersAmountUsd = 0
  ): RiskEvaluationResult {
    const pendingOrders: OrderRecord[] = Array.isArray(pendingOrdersInput) ? pendingOrdersInput : [];
    const pendingOrdersCount = Array.isArray(pendingOrdersInput) ? pendingOrdersInput.length : pendingOrdersInput;
    const isProtectiveSell = PROTECTIVE_SELL_SIGNALS.includes(signal.type);

    // 0. Circuit Breaker Check — Only allow protective sells
    if (this.circuitBreakerTriggered && !isProtectiveSell) {
      return { approved: false, rejectionReason: `[Risk Block] 🚨 Circuit Breaker active — Daily loss limit exceeded. Only protective sells allowed.` };
    }

    // 1. Bot State Check
    if (botState !== 'RUNNING' && signal.type !== 'EMERGENCY_FULL_EXIT') {
      return { approved: false, rejectionReason: `[Risk Block] Bot is currently in ${botState} state.` };
    }

    // 2. Market Data Stale Check (Never open new buy orders on stale/disconnected market, allow protective stop exit)
    if (marketState !== 'LIVE' && !isProtectiveSell) {
      return { approved: false, rejectionReason: `[Risk Block] Market data feed is currently ${marketState}.` };
    }

    // 3. Pending Order Collision Check:
    if (isProtectiveSell) {
      // For protective SELLs: allow even if pending BUYs exist, BUT block if identical protective SELL is already pending!
      const hasIdenticalPendingSell = pendingOrders.some(
        (o) => o.side === 'SELL' && (o.signalType === signal.type || o.reason.includes(signal.type))
      );
      if (hasIdenticalPendingSell) {
        return {
          approved: false,
          rejectionReason: `[Risk Block] Identical protective SELL (${signal.type}) is already pending execution.`
        };
      }
    } else {
      // For BUYs and other normal signals: strictly block if ANY order is pending or exposure is reserved
      if (pendingOrdersCount > 0 || this.reservedBuyExposureUsd > 0) {
        return {
          approved: false,
          rejectionReason: `[Risk Block] Active order is currently pending execution (Collision strictly blocked).`
        };
      }
    }

    // 4. Cooldown Check (Except for Absolute Stop and Emergency Exit)
    if (
      Date.now() < position.cooldownUntil &&
      signal.type !== 'ABSOLUTE_STOP_EXIT' &&
      signal.type !== 'EMERGENCY_FULL_EXIT'
    ) {
      const remainingSec = Math.ceil((position.cooldownUntil - Date.now()) / 1000);
      return { approved: false, rejectionReason: `[Risk Block] Cooldown active for ${remainingSec}s (${position.cooldownReason}).` };
    }

    // 5. Handle SELL Signals
    if (signal.type === 'TRAILING_STOP_EXIT') {
      const TRAILING_PARTIAL_RATIO = 0.5; // 한 번에 보유 물량의 50%만 익절
      const DUST_GUARD_USD = 10000; // 업비트 최소 주문(5,000원)보다 여유 있게 설정한 안전 버퍼

      if (position.amount <= 0) {
        return { approved: false, rejectionReason: `[Risk Block] No coin position available for trailing take-profit.` };
      }

      let volume = Number((position.amount * TRAILING_PARTIAL_RATIO).toFixed(6));
      const remainingValueUsd = (position.amount - volume) * currentPrice;

      // 부분 매도 후 남는 물량이 더스트 수준이면, 어차피 다음 사이클에서 또 팔아야 하니 그냥 전량 매도
      if (remainingValueUsd < DUST_GUARD_USD) {
        volume = position.amount;
      }

      if (volume <= 0) {
        return { approved: false, rejectionReason: `[Risk Block] Trailing take-profit volume too small.` };
      }

      const clientOrderId = `ORD_${signal.type}_${Date.now()}_${Math.random().toString(36).substring(7)}`;
      return {
        approved: true,
        calculatedVolume: volume,
        orderRequest: {
          clientOrderId,
          signalId: signal.id,
          signalType: signal.type,
          symbol: signal.symbol,
          side: 'SELL',
          requestedVolume: volume,
          limitPrice: roundDownToTick(currentPrice * 0.985),
          reason: signal.reason,
          createdAt: Date.now()
        }
      };
    }

    if (
      signal.type === 'ABSOLUTE_STOP_EXIT' ||
      signal.type === 'EMERGENCY_FULL_EXIT'
    ) {
      const volume = position.amount;
      if (volume <= 0) {
        return { approved: false, rejectionReason: `[Risk Block] No coin position available to sell.` };
      }
      const clientOrderId = `ORD_${signal.type}_${Date.now()}_${Math.random().toString(36).substring(7)}`;
      return {
        approved: true,
        calculatedVolume: volume,
        orderRequest: {
          clientOrderId,
          signalId: signal.id,
          signalType: signal.type,
          symbol: signal.symbol,
          side: 'SELL',
          requestedVolume: volume,
          limitPrice: roundDownToTick(currentPrice * 0.985),
          reason: signal.reason,
          createdAt: Date.now()
        }
      };
    }

    if (signal.type === 'PARTIAL_LOSS_CUT' || signal.type === 'EMERGENCY_TREND_CUT') {
      const cutRatio = signal.type === 'EMERGENCY_TREND_CUT' ? 0.4 : (this.params.partialLossCutPercent / 100);
      const volume = Number((position.amount * cutRatio).toFixed(6));
      if (volume <= 0 || position.amount <= 0) {
        return { approved: false, rejectionReason: `[Risk Block] Insufficient position volume for partial cut.` };
      }
      const clientOrderId = `ORD_${signal.type}_${Date.now()}_${Math.random().toString(36).substring(7)}`;
      return {
        approved: true,
        calculatedVolume: volume,
        orderRequest: {
          clientOrderId,
          signalId: signal.id,
          signalType: signal.type,
          symbol: signal.symbol,
          side: 'SELL',
          requestedVolume: volume,
          limitPrice: roundDownToTick(currentPrice * 0.985),
          reason: signal.reason,
          createdAt: Date.now()
        }
      };
    }

    // 6. Handle BUY Signals with Global Max Exposure & Reservation
    if (
      signal.type === 'ENTRY_BUY' ||
      signal.type === 'BREAKOUT_BUY' ||
      signal.type === 'DCA_BUY' ||
      signal.type === 'PYRAMID_BUY' ||
      signal.type === 'REENTRY_BUY'
    ) {
      const limits = this.calculateExposureLimits(actualUsdBalance, position.amount, currentPrice, pendingOrdersAmountUsd);

      if (limits.remainingAllowableExposureUsd < currentPrice) {
        return {
          approved: false,
          rejectionReason: `[Risk Block] Global Max Position Exposure reached (Max: $${Math.round(limits.maxPositionAmountUsd).toLocaleString()}, Current + Pending: $${Math.round(limits.currentExposureUsd + limits.pendingExposureUsd).toLocaleString()}).`
        };
      }

      // Base order budget calculation — use dynamic (regime-aware) ratio when AutoPilot is on
      const dynamicRatio = signal.indicatorSnapshot?.dynamicOrderRatio;
      const effectiveOrderRatio = (this.params.autoPilotEnabled && typeof dynamicRatio === 'number' && dynamicRatio > 0)
        ? dynamicRatio / 100
        : (this.params.orderRatio || 25) / 100;
      let targetBudget = limits.totalCapitalUsd * effectiveOrderRatio;

      if (signal.type === 'DCA_BUY') {
        const nextSlot = position.dcaSlots.find((s) => s.status === 'AVAILABLE');
        const scale = Math.pow(this.params.safetyOrderVolumeScale, nextSlot ? nextSlot.slotNumber : 1);
        targetBudget *= scale;
      }

      // Strict Clamp: Never exceed actual available USD or Global Max Exposure limit
      const finalBudget = Math.min(targetBudget, actualUsdBalance * 0.98, limits.remainingAllowableExposureUsd);

      // Whole share calculation
      const calculatedShares = Math.floor(finalBudget / currentPrice);

      if (calculatedShares < 1) {
        return { approved: false, rejectionReason: `[Risk Block] Available budget ($${Math.round(finalBudget).toLocaleString()}) is below 1 share price ($${currentPrice.toFixed(2)}). Order skipped.` };
      }

      const clientOrderId = `ORD_${signal.type}_${Date.now()}_${Math.random().toString(36).substring(7)}`;

      return {
        approved: true,
        calculatedBudgetUsd: finalBudget, // keep for logging/tests
        orderRequest: {
          clientOrderId,
          signalId: signal.id,
          signalType: signal.type,
          symbol: signal.symbol,
          side: 'BUY',
          requestedVolume: calculatedShares,
          reason: signal.reason,
          createdAt: Date.now()
        }
      };
    }

    return { approved: false, rejectionReason: `[Risk Block] Unknown signal type: ${signal.type}` };
  }

  private loadReservations() {
    try {
      if (fs.existsSync(RESERVATION_FILE)) {
        const raw = fs.readFileSync(RESERVATION_FILE, 'utf-8');
        const list: ExposureReservation[] = JSON.parse(raw);
        list.forEach((r) => {
          // If a reservation is older than 5 minutes and still RESERVED, auto-release it
          if (r.status === 'RESERVED' && (Date.now() - r.createdAt) > 300000) {
            r.status = 'RELEASED';
          }
          this.reservations.set(r.clientOrderId, r);
        });
        this.recalculateReservedExposure();
        console.log(`[GlobalRiskGovernor] Exposure Reservations restored: $${Math.round(this.reservedBuyExposureUsd).toLocaleString()}`);
      }
    } catch (e) {
      console.error('[GlobalRiskGovernor] Failed to load exposure reservations:', e);
    }
  }

  private saveReservations() {
    try {
      const dir = path.dirname(RESERVATION_FILE);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
      const list = Array.from(this.reservations.values()).slice(-100);
      const tmpFile = RESERVATION_FILE + '.tmp';
      fs.writeFileSync(tmpFile, JSON.stringify(list, null, 2), 'utf-8');
      fs.renameSync(tmpFile, RESERVATION_FILE);
    } catch (e) {
      console.error('[GlobalRiskGovernor] Failed to save exposure reservations:', e);
    }
  }
}
