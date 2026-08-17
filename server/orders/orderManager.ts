import fs from 'fs';
import path from 'path';
import { OrderRequest, OrderRecord, OrderStatus, ApiKeys } from '../types/trading';
import { KoreaInvestmentClient, KoreaInvestmentOrderResponse } from '../exchanges/koreainvestment';
import { ApiGateway } from '../gateway/apiGateway';
import { GlobalRiskGovernor } from '../risk/globalRiskGovernor';

const ORDERS_FILE = path.join(process.cwd(), 'data', 'order_history.json');
const PROCESSED_SIGNALS_FILE = path.join(process.cwd(), 'data', 'processed_signals.json');

const FILL_CONFIRM_MAX_RETRIES = 5;
const FILL_CONFIRM_INTERVAL_MS = 600; // 600ms between polls → max ~3s total

export class OrderManager {
  private kiClient: KoreaInvestmentClient;
  private apiGateway: ApiGateway;
  private riskGovernor?: GlobalRiskGovernor;
  private onOrderUpdated?: (record: OrderRecord, prevFilledVolume: number) => void;
  private lastApiKeys?: ApiKeys;
  private orders: Map<string, OrderRecord> = new Map();
  private processedSignalIds: Set<string> = new Set();
  private partialFillWatchTimer: NodeJS.Timeout | null = null;
  private watchingOrderIds: Set<string> = new Set();

  constructor(
    riskGovernor?: GlobalRiskGovernor,
    onOrderUpdated?: (record: OrderRecord, prevFilledVolume: number) => void
  ) {
    this.kiClient = new KoreaInvestmentClient();
    this.apiGateway = ApiGateway.getInstance();
    this.riskGovernor = riskGovernor;
    this.onOrderUpdated = onOrderUpdated;
    this.loadProcessedSignalIds();
    this.loadOrdersFromFile();
    this.startPartialFillWatcher();
  }

  public setRiskGovernor(governor: GlobalRiskGovernor) {
    this.riskGovernor = governor;
  }

  public setOnOrderUpdated(cb: (record: OrderRecord, prevFilledVolume: number) => void) {
    this.onOrderUpdated = cb;
  }

  public setApiKeysForWatcher(keys: ApiKeys) {
    this.lastApiKeys = keys;
  }

  /**
   * Returns list of currently pending orders (ORDER_SUBMITTING, ORDER_SUBMITTED, OPEN, PARTIALLY_FILLED, UNKNOWN).
   */
  public getPendingOrders(): OrderRecord[] {
    const list: OrderRecord[] = [];
    for (const order of this.orders.values()) {
      if (
        order.status === 'ORDER_SUBMITTING' ||
        order.status === 'ORDER_SUBMITTED' ||
        order.status === 'OPEN' ||
        order.status === 'PARTIALLY_FILLED' ||
        order.status === 'UNKNOWN_PENDING_RECONCILIATION'
      ) {
        list.push({ ...order });
      }
    }
    return list;
  }

  public getPendingOrdersCount(): number {
    return this.getPendingOrders().length;
  }

  public hasSignalBeenProcessed(signalId: string): boolean {
    return this.processedSignalIds.has(signalId);
  }

  public getAllOrders(): OrderRecord[] {
    return Array.from(this.orders.values());
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  // ──────────────────────────────────────────────────────────
  // Processed Signals Persistence
  // ──────────────────────────────────────────────────────────
  private loadProcessedSignalIds() {
    try {
      if (fs.existsSync(PROCESSED_SIGNALS_FILE)) {
        const raw = fs.readFileSync(PROCESSED_SIGNALS_FILE, 'utf-8');
        const list: string[] = JSON.parse(raw);
        list.forEach((id) => this.processedSignalIds.add(id));
        console.log(`[OrderManager] Loaded ${this.processedSignalIds.size} processed signal IDs from file.`);
      }
    } catch (e) {
      console.error('[OrderManager] Failed to load processed signal IDs:', e);
    }
  }

  private saveProcessedSignalIds() {
    try {
      const dir = path.dirname(PROCESSED_SIGNALS_FILE);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
      const list = Array.from(this.processedSignalIds).slice(-1000); // keep last 1000
      const tmpFile = PROCESSED_SIGNALS_FILE + '.tmp';
      fs.writeFileSync(tmpFile, JSON.stringify(list, null, 2), 'utf-8');
      fs.renameSync(tmpFile, PROCESSED_SIGNALS_FILE);
    } catch (e) {
      console.error('[OrderManager] Failed to save processed signal IDs:', e);
    }
  }

  // ──────────────────────────────────────────────────────────
  // State Mapping & Fill Data Extraction (KI)
  // ──────────────────────────────────────────────────────────
  private mapKIState(kiState: string, executedVolume: number, remainingVolume: number): OrderStatus {
    if (kiState === 'done') return 'FILLED';
    if (kiState === 'cancel') {
      if (executedVolume > 0) return 'PARTIALLY_FILLED';
      return 'CANCELLED';
    }
    if (kiState === 'wait' || kiState === 'watch') {
      if (executedVolume > 0 && remainingVolume > 0) return 'PARTIALLY_FILLED';
      return 'OPEN';
    }
    return 'UNKNOWN';
  }

  private extractKIFillData(order: KoreaInvestmentOrderResponse): { executedVolume: number; avgFillPrice: number; totalFee: number } {
    const executedVolume = parseFloat(order.executed_volume) || 0;
    const totalFee = 0; // KI specific fee handling missing

    let avgFillPrice = 0;
    if (order.avgFillPrice > 0) {
      avgFillPrice = order.avgFillPrice;
    } else if (executedVolume > 0 && order.price) {
      avgFillPrice = parseFloat(order.price) || 0;
    }

    return { executedVolume, avgFillPrice, totalFee };
  }

  // ──────────────────────────────────────────────────────────
  // Polling Order Status (KI)
  // ──────────────────────────────────────────────────────────
  private async pollOrderStatus(
    accessKey: string,
    secretKey: string,
    uuid: string
  ): Promise<KoreaInvestmentOrderResponse | null> {
    let currentInterval = 600;
    for (let attempt = 1; attempt <= FILL_CONFIRM_MAX_RETRIES; attempt++) {
      await this.sleep(currentInterval);
      try {
        const queryRes = await this.kiClient.getOrder(accessKey, secretKey, '12345678-01', uuid);
        if (queryRes.success && queryRes.order) {
          const state = queryRes.order.state;
          if (state === 'done' || state === 'cancel') {
            return queryRes.order;
          }
          if (attempt === FILL_CONFIRM_MAX_RETRIES) {
            return queryRes.order;
          }
        }
      } catch (e) {
        console.warn(`[OrderManager] KI poll attempt ${attempt}/${FILL_CONFIRM_MAX_RETRIES} failed:`, e);
      }
      currentInterval = Math.floor(currentInterval * 1.5);
    }
    return null;
  }

  // ──────────────────────────────────────────────────────────
  // Reconciliation Logic (KI)
  // ──────────────────────────────────────────────────────────
  public async reconcileOrder(
    clientOrderId: string,
    exchangeUuid: string | undefined,
    symbol: string,
    side: 'BUY' | 'SELL',
    accessKey: string,
    secretKey: string
  ): Promise<{ found: boolean; order?: KoreaInvestmentOrderResponse }> {
    // Step 1: Query by identifier
    try {
      const idRes = await this.kiClient.getOrder(accessKey, secretKey, '12345678-01', clientOrderId);
      if (idRes.success && idRes.order) {
        console.log(`[OrderManager] ✅ KI Reconcile Step 1: Found by identifier '${clientOrderId}' (state=${idRes.order.state})`);
        return { found: true, order: idRes.order };
      }
    } catch (e) {
      console.warn('[OrderManager] KI Reconcile Step 1 failed:', e);
    }

    // Step 2: Query by uuid
    if (exchangeUuid) {
      try {
        const uuidRes = await this.kiClient.getOrder(accessKey, secretKey, '12345678-01', exchangeUuid);
        if (uuidRes.success && uuidRes.order) {
          console.log(`[OrderManager] ✅ KI Reconcile Step 2: Found by uuid '${exchangeUuid}' (state=${uuidRes.order.state})`);
          return { found: true, order: uuidRes.order };
        }
      } catch (e) {
        console.warn('[OrderManager] KI Reconcile Step 2 failed:', e);
      }
    }

    // Step 3: Scan open orders
    try {
      const openRes = await this.kiClient.getOpenOrders(accessKey, secretKey, symbol);
      if (openRes.success && Array.isArray(openRes.orders)) {
        const sideKey = side === 'BUY' ? 'bid' : 'ask';
        const match = openRes.orders.find((o: any) =>
          o.side === sideKey && o.identifier === clientOrderId
        );
        if (match) {
          console.log(`[OrderManager] ✅ KI Reconcile Step 3: Found in open orders list`);
          return { found: true, order: match };
        }
      }
    } catch (e) {
      console.warn('[OrderManager] KI Reconcile Step 3 failed:', e);
    }

    console.warn(`[OrderManager] ⚠️ KI Reconcile EXHAUSTED: Order '${clientOrderId}' not found on exchange.`);
    return { found: false };
  }

  // ──────────────────────────────────────────────────────────
  // Submit Order (KI Exclusive)
  // ──────────────────────────────────────────────────────────
  public async submitOrder(
    req: OrderRequest,
    apiKeys: ApiKeys,
    exchange: 'KOREAINVESTMENT' = 'KOREAINVESTMENT',
    onFilled: (record: OrderRecord) => void,
    onError: (error: string) => void
  ): Promise<OrderRecord> {
    if (this.processedSignalIds.has(req.signalId)) {
      throw new Error(`[OrderManager] Signal ID ${req.signalId} has already been processed (Duplicate prevented).`);
    }

    this.processedSignalIds.add(req.signalId);
    this.saveProcessedSignalIds();
    this.lastApiKeys = apiKeys;

    const record: OrderRecord = {
      id: `ORD_${Date.now()}_${Math.random().toString(36).substring(7)}`,
      clientOrderId: req.clientOrderId,
      signalId: req.signalId,
      signalType: req.signalType,
      symbol: req.symbol,
      side: req.side,
      status: 'ORDER_SUBMITTING',
      requestedBudgetOrVolume: req.requestedAmountUsd || req.requestedVolume || 0,
      filledVolume: 0,
      avgFillPrice: 0,
      fee: 0,
      createdAt: Date.now(),
      updatedAt: Date.now(),
      reason: req.reason,
      fills: []
    };

    this.orders.set(record.id, record);
    this.saveOrdersToFile();

    // Auto-reserve exposure for BUY orders if riskGovernor is attached
    if (req.side === 'BUY' && req.requestedAmountUsd && this.riskGovernor) {
      this.riskGovernor.reserveExposure(req.clientOrderId, req.requestedAmountUsd);
    }

    try {
      const accessKey = apiKeys.koreaAppKey;
      const secretKey = apiKeys.koreaAppSecret;
      if (!accessKey || !secretKey) {
        throw new Error('KI API keys are not configured.');
      }

      const priority = req.side === 'SELL' ? 1 : 2;
      let submitResponse: { success: boolean; orderId?: string; raw?: any; error?: string } | null = null;

      try {
        submitResponse = await this.apiGateway.enqueue(priority, async () => {
          if (req.side === 'BUY') {
            return await this.kiClient.executeOrder(
              accessKey, secretKey, apiKeys.koreaAccountNumber || '00000000-01', req.symbol, 'BUY',
              { volume: req.requestedVolume, limitPrice: req.limitPrice || 0 }, // Using volume instead of dollar budget
              req.clientOrderId
            );
          } else {
            return await this.kiClient.executeOrder(
              accessKey, secretKey, apiKeys.koreaAccountNumber || '00000000-01', req.symbol, 'SELL',
              { volume: req.requestedVolume, limitPrice: req.limitPrice },
              req.clientOrderId
            );
          }
        });
      } catch (netErr: any) {
        console.warn(`[OrderManager] ⚠️ KI network error on submit: ${netErr.message}. Starting reconciliation...`);
        record.status = 'UNKNOWN_PENDING_RECONCILIATION';
        record.error = netErr.message;
        this.saveOrdersToFile();

        await this.sleep(1500);

        const reconcileRes = await this.reconcileOrder(
          req.clientOrderId, record.exchangeOrderId, req.symbol, req.side, accessKey, secretKey
        );

        if (reconcileRes.found && reconcileRes.order) {
          this.applyOrderState(record, reconcileRes.order, onFilled, onError, 'SUBMIT_FLOW');
        } else {
          record.status = 'UNKNOWN_PENDING_RECONCILIATION';
          record.error = 'Timeout: order status unconfirmed after reconciliation. Blocking until resolved.';
          record.updatedAt = Date.now();
          this.saveOrdersToFile();
          onError(record.error);
        }
        return record;
      }

      if (submitResponse && submitResponse.success && submitResponse.orderId) {
        record.exchangeOrderId = submitResponse.orderId;
        record.status = 'ORDER_SUBMITTED';
        record.updatedAt = Date.now();
        this.saveOrdersToFile();

        const confirmedOrder = await this.pollOrderStatus(accessKey, secretKey, submitResponse.orderId);
        if (confirmedOrder) {
          this.applyOrderState(record, confirmedOrder, onFilled, onError, 'SUBMIT_FLOW');
        } else {
          const reconcileRes = await this.reconcileOrder(
            req.clientOrderId, submitResponse.orderId, req.symbol, req.side, accessKey, secretKey
          );
          if (reconcileRes.found && reconcileRes.order) {
            this.applyOrderState(record, reconcileRes.order, onFilled, onError, 'SUBMIT_FLOW');
          } else {
            record.status = 'UNKNOWN_PENDING_RECONCILIATION';
            record.updatedAt = Date.now();
            this.saveOrdersToFile();
            onError('Order submitted but fill status unconfirmed after reconciliation');
          }
        }
      } else if (submitResponse) {
        record.status = 'REJECTED';
        record.error = submitResponse.error || 'KI order rejected';
        record.updatedAt = Date.now();
        this.saveOrdersToFile();
        if (req.side === 'BUY' && this.riskGovernor) {
          this.riskGovernor.releaseExposure(req.clientOrderId);
        }
        onError(record.error);
      }
    } catch (err: any) {
      record.status = 'REJECTED';
      record.error = err.message;
      record.updatedAt = Date.now();
      this.saveOrdersToFile();
      if (req.side === 'BUY' && this.riskGovernor) {
        this.riskGovernor.releaseExposure(req.clientOrderId);
      }
      onError(err.message);
    }

    return record;
  }

  // ──────────────────────────────────────────────────────────
  // Applying Confirmed States (KI) & Fill Notification
  // ──────────────────────────────────────────────────────────
  public applyOrderState(
    record: OrderRecord,
    exchangeOrder: KoreaInvestmentOrderResponse,
    onFilled: (record: OrderRecord) => void,
    onError: (error: string) => void,
    source: 'SUBMIT_FLOW' | 'WATCHER' = 'SUBMIT_FLOW'
  ) {
    const prevStatus = record.status;
    const prevFilledVolume = record.filledVolume;

    record.exchangeOrderId = exchangeOrder.uuid;
    const { executedVolume, avgFillPrice, totalFee } = this.extractKIFillData(exchangeOrder);
    const remainingVolume = (parseFloat(exchangeOrder.volume || "0") - executedVolume);
    const status = this.mapKIState(exchangeOrder.state, executedVolume, remainingVolume);

    record.status = status;
    record.filledVolume = executedVolume;
    record.avgFillPrice = avgFillPrice;
    record.fee = totalFee;
    record.updatedAt = Date.now();
    record.error = undefined;
    this.saveOrdersToFile();

    console.log(`[OrderManager] 📊 KI confirmed (${source}): uuid=${exchangeOrder.uuid}, state=${exchangeOrder.state}, executed=${executedVolume}, avgPrice=$${Math.round(avgFillPrice).toLocaleString()}`);

    if (status === 'FILLED') {
      if (record.side === 'BUY' && this.riskGovernor) {
        this.riskGovernor.commitExposure(record.clientOrderId);
      }
      this.watchingOrderIds.delete(record.id);
      onFilled(record);

      // Async fill notification guard: ONLY when coming from WATCHER/Reconciliation AND there is new fill progress
      if (source === 'WATCHER' && (prevStatus !== 'FILLED' || executedVolume > prevFilledVolume)) {
        this.onOrderUpdated?.(record, prevFilledVolume);
      }
    } else if (status === 'PARTIALLY_FILLED') {
      this.watchingOrderIds.add(record.id);
      if (executedVolume > 0) {
        onFilled(record);
      }
      if (source === 'WATCHER' && executedVolume > prevFilledVolume) {
        this.onOrderUpdated?.(record, prevFilledVolume);
      }
    } else if (status === 'CANCELLED' || status === 'REJECTED') {
      if (record.side === 'BUY' && this.riskGovernor) {
        this.riskGovernor.releaseExposure(record.clientOrderId);
      }
      this.watchingOrderIds.delete(record.id);
      onError(`Order ${status}: executed_volume=${executedVolume}`);
    }
  }

  // ──────────────────────────────────────────────────────────
  // Startup Reconciliation for Pending Orders (KI)
  // ──────────────────────────────────────────────────────────
  public async reconcilePendingOrdersOnStartup(
    apiKeys: ApiKeys,
    exchange: 'KOREAINVESTMENT' = 'KOREAINVESTMENT',
    symbol: string = 'USD-ETH'
  ): Promise<number> {
    console.log(`[OrderManager] 🔄 Reconciling pending orders on startup for KI...`);
    this.lastApiKeys = apiKeys;
    let reconciledCount = 0;

    const pending = this.getPendingOrders();
    for (const ord of pending) {
      try {
        if (apiKeys.koreaAppKey && apiKeys.koreaAppSecret) {
          const res = await this.reconcileOrder(
            ord.clientOrderId,
            ord.exchangeOrderId,
            symbol,
            ord.side,
            apiKeys.koreaAppKey,
            apiKeys.koreaAppSecret
          );
          if (res.found && res.order) {
            this.applyOrderState(ord, res.order, () => {}, () => {}, 'WATCHER');
            reconciledCount++;
          }
        }
      } catch (e) {
        console.error(`[OrderManager] Failed to reconcile pending order ${ord.clientOrderId} on startup:`, e);
      }
    }

    console.log(`[OrderManager] Startup reconciliation completed. Reconciled ${reconciledCount}/${pending.length} pending orders.`);
    return reconciledCount;
  }

  // ──────────────────────────────────────────────────────────
  // Background Partial Fill Watcher
  // ──────────────────────────────────────────────────────────
  private startPartialFillWatcher() {
    if (this.partialFillWatchTimer) return;
    this.partialFillWatchTimer = setInterval(async () => {
      if (!this.lastApiKeys?.koreaAppKey || !this.lastApiKeys?.koreaAppSecret) return;

      const STALE_ORDER_TIMEOUT_MS = 60000;   // 60 seconds for OPEN/PARTIALLY_FILLED
      const UNKNOWN_ORDER_TIMEOUT_MS = 120000; // 120 seconds for UNKNOWN_PENDING_RECONCILIATION
      const now = Date.now();

      // 1. Check watched orders (PARTIALLY_FILLED / OPEN)
      for (const orderId of Array.from(this.watchingOrderIds)) {
        const ord = this.orders.get(orderId);
        if (!ord || (ord.status !== 'PARTIALLY_FILLED' && ord.status !== 'OPEN')) {
          this.watchingOrderIds.delete(orderId);
          continue;
        }

        const elapsed = now - ord.createdAt;

        // Auto-cancel stale orders after 60 seconds
        if (elapsed > STALE_ORDER_TIMEOUT_MS && ord.exchangeOrderId) {
          console.warn(`[OrderManager] ⏰ Stale order detected (${Math.round(elapsed / 1000)}s): ${ord.clientOrderId}. Auto-cancelling...`);
          try {
            const cancelRes = { success: false, error: 'Cancel not supported in KI' };
            if (false) { // Skip cancel processing for now
            } else {
              console.warn(`[OrderManager] ⚠️ Cancel failed for ${ord.clientOrderId}: ${cancelRes.error}`);
            }
          } catch (e) {
            console.warn(`[OrderManager] Cancel error for ${ord.clientOrderId}:`, e);
          }
          continue;
        }

        // Normal reconciliation for non-stale watched orders
        try {
          const res = await this.reconcileOrder(
            ord.clientOrderId,
            ord.exchangeOrderId,
            ord.symbol,
            ord.side,
            this.lastApiKeys.koreaAppKey,
            this.lastApiKeys.koreaAppSecret
          );
          if (res.found && res.order) {
            this.applyOrderState(ord, res.order, () => {}, () => {}, 'WATCHER');
          }
        } catch (e) {
          console.warn(`[OrderManager] Partial fill watcher: reconcile failed for ${ord.clientOrderId}`, e);
        }
      }

      // 2. Check UNKNOWN_PENDING_RECONCILIATION orders (not in watchingOrderIds)
      for (const ord of this.orders.values()) {
        if (ord.status !== 'UNKNOWN_PENDING_RECONCILIATION') continue;
        const elapsed = now - ord.updatedAt;
        if (elapsed <= UNKNOWN_ORDER_TIMEOUT_MS) continue;

        console.warn(`[OrderManager] ⏰ UNKNOWN order timeout (${Math.round(elapsed / 1000)}s): ${ord.clientOrderId}. Force-releasing...`);

        // Try one last reconciliation
        try {
          const res = await this.reconcileOrder(
            ord.clientOrderId,
            ord.exchangeOrderId,
            ord.symbol,
            ord.side,
            this.lastApiKeys.koreaAppKey,
            this.lastApiKeys.koreaAppSecret
          );
          if (res.found && res.order) {
            this.applyOrderState(ord, res.order, () => {}, () => {}, 'WATCHER');
            continue;
          }
        } catch {}

        // If still unresolved, force-release
        ord.status = 'CANCELLED';
        ord.error = 'Force-released after UNKNOWN timeout (120s)';
        ord.updatedAt = Date.now();
        if (ord.side === 'BUY' && this.riskGovernor) {
          this.riskGovernor.releaseExposure(ord.clientOrderId);
        }
        this.saveOrdersToFile();
        console.log(`[OrderManager] 🔓 Force-released UNKNOWN order: ${ord.clientOrderId}`);
      }
    }, 4000);

    if (this.partialFillWatchTimer.unref) {
      this.partialFillWatchTimer.unref();
    }
  }

  public getWatchingOrderIdsCount(): number {
    return this.watchingOrderIds.size;
  }

  private loadOrdersFromFile() {
    try {
      if (fs.existsSync(ORDERS_FILE)) {
        const raw = fs.readFileSync(ORDERS_FILE, 'utf-8');
        const list: OrderRecord[] = JSON.parse(raw);
        list.forEach((ord) => {
          this.orders.set(ord.id, ord);
          if (ord.signalId) {
            this.processedSignalIds.add(ord.signalId);
          }
        });
        console.log(`[OrderManager] Restored ${this.orders.size} orders from history file.`);
      }
    } catch (e) {
      console.error('[OrderManager] Failed to load order history:', e);
    }
  }

  private saveOrdersToFile() {
    try {
      const dir = path.dirname(ORDERS_FILE);
      if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
      const list = Array.from(this.orders.values()).slice(-200);
      const tmpFile = ORDERS_FILE + '.tmp';
      fs.writeFileSync(tmpFile, JSON.stringify(list, null, 2), 'utf-8');
      fs.renameSync(tmpFile, ORDERS_FILE);
    } catch (e) {
      console.error('[OrderManager] Failed to save order history:', e);
    }
  }
}
