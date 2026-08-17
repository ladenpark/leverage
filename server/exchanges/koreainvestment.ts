import WebSocket, { RawData } from 'ws';
import crypto from 'crypto';

export interface KoreaInvestmentCandle {
  market: string;
  candle_date_time_utc: string;
  opening_price: number;
  high_price: number;
  low_price: number;
  trade_price: number;
  timestamp: number;
  candle_acc_trade_volume: number;
}

export interface KoreaInvestmentTickerData {
  symbol: string;
  price: number;
  change24h: number;
  high24h: number;
  low24h: number;
  volume24h: number;
  timestamp: number;
}

export interface KoreaInvestmentOrderResponse {
  uuid: string;
  side: 'bid' | 'ask';
  ord_type: string;
  price: string | null;
  state: 'wait' | 'done' | 'cancel';
  market: string;
  created_at: string;
  volume: string | null;
  executed_volume: string;
  avgFillPrice: number;
}

const BASE_URL = 'https://openapi.koreainvestment.com:9443';
const WS_URL = 'ws://ops.koreainvestment.com:21000';

export class KoreaInvestmentClient {
  private ws: WebSocket | null = null;
  private currentMarket: string = 'TQQQ';
  private onTickerCallback?: (data: KoreaInvestmentTickerData) => void;
  private reconnectTimer: NodeJS.Timeout | null = null;
  
  private cachedToken: string | null = null;
  private tokenExpiry: number = 0;
  private cachedApprovalKey: string | null = null;
  
  constructor() {}

  public static formatMarket(rawSymbol: string): string {
    return rawSymbol.replace(/^(NAS|NYSE|AMEX)-/, '').toUpperCase();
  }

  // Token Management
  private async getAccessToken(appKey: string, appSecret: string): Promise<string> {
    if (this.cachedToken && Date.now() < this.tokenExpiry) {
      return this.cachedToken;
    }
    
    try {
      const res = await fetch(`${BASE_URL}/oauth2/tokenP`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          grant_type: 'client_credentials',
          appkey: appKey,
          appsecret: appSecret
        })
      });
      const data = await res.json();
      if (data.access_token) {
        this.cachedToken = data.access_token;
        this.tokenExpiry = Date.now() + (23 * 60 * 60 * 1000); 
        return this.cachedToken;
      }
      throw new Error('Failed to get access token');
    } catch (err: any) {
      console.error('[KI] Auth Error:', err.message);
      throw err;
    }
  }

  
  private async fetchWithAuth(url: string, options: RequestInit, appKey: string, appSecret: string): Promise<Response> {
    let token = await this.getAccessToken(appKey, appSecret);
    const headers = { ...options.headers, 'authorization': `Bearer ${token}` };
    let res = await fetch(url, { ...options, headers });
    
    // Check if token expired (401 or KI specific error)
    if (res.status === 401 || res.status === 403) {
      console.log('[KI] Token expired or invalid, regenerating...');
      this.cachedToken = null;
      token = await this.getAccessToken(appKey, appSecret);
      headers['authorization'] = `Bearer ${token}`;
      res = await fetch(url, { ...options, headers });
    }
    return res;
  }

  private async getApprovalKey(appKey: string, appSecret: string): Promise<string> {
    if (this.cachedApprovalKey) return this.cachedApprovalKey;
    try {
      const res = await fetch(`${BASE_URL}/oauth2/Approval`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          grant_type: 'client_credentials',
          appkey: appKey,
          secretkey: appSecret
        })
      });
      const data = await res.json();
      if (data.approval_key) {
        this.cachedApprovalKey = data.approval_key;
        return this.cachedApprovalKey;
      }
      throw new Error('Failed to get approval key');
    } catch (err: any) {
      console.error('[KI] Approval Key Error:', err.message);
      throw err;
    }
  }

  // Fetch klines for ATR
  public async fetchCandles(
    market: string = 'TQQQ',
    count: number = 30,
    unit: string = 'minutes/1',
    appKey?: string,
    appSecret?: string
  ): Promise<KoreaInvestmentCandle[]> {
    if (!appKey || !appSecret) {
      console.warn('[KI] Missing keys for fetchCandles');
      return [];
    }
    const formattedMarket = KoreaInvestmentClient.formatMarket(market);
    
    try {
      const token = await this.getAccessToken(appKey, appSecret);
      
      const excd = 'NAS'; 
      const url = `${BASE_URL}/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice?AUTH=&EXCD=${excd}&SYMB=${formattedMarket}&NMIN=1&PINC=1&NEXT=&NREC=${count}&FILL=&KEYB=`;
      
      const res = await fetch(url, {
        headers: {
          'content-type': 'application/json',
          'authorization': `Bearer ${token}`,
          'appkey': appKey,
          'appsecret': appSecret,
          'tr_id': 'HHDFS76950200', 
          'tr_cont': ''
        }
      });
      
      const data = await res.json();
      if (data.rt_cd !== '0') {
        throw new Error(`KI API Error: ${data.msg1}`);
      }
      
      if (!data.output2 || !Array.isArray(data.output2)) return [];
      
      return data.output2.map((item: any) => {
        const dt = `${item.stck_bsop_date} ${item.stck_cntg_hour}`; 
        return {
          market: formattedMarket,
          candle_date_time_utc: dt,
          opening_price: parseFloat(item.oprc),
          high_price: parseFloat(item.hgpr),
          low_price: parseFloat(item.lwpr),
          trade_price: parseFloat(item.last),
          timestamp: Date.now(), 
          candle_acc_trade_volume: parseFloat(item.vola)
        };
      }).reverse(); 
    } catch (err) {
      console.error('[KI] Failed to fetch candles:', err);
      return [];
    }
  }

  public async subscribeTicker(market: string, onTicker: (data: KoreaInvestmentTickerData) => void, appKey: string, appSecret: string) {
    this.currentMarket = KoreaInvestmentClient.formatMarket(market);
    this.onTickerCallback = onTicker;
    try {
      const approvalKey = await this.getApprovalKey(appKey, appSecret);
      this.connectWs(approvalKey);
    } catch (e) {
      console.error('[KI] Cannot subscribe without approval key');
    }
  }

  private connectWs(approvalKey: string) {
    if (this.ws) {
      try { this.ws.close(); } catch {}
    }

    console.log(`[KI WS] Connecting to ${WS_URL} for ${this.currentMarket}`);
    this.ws = new WebSocket(WS_URL);

    this.ws.on('open', () => {
      console.log(`[KI WS] Connected. Subscribing to ${this.currentMarket}`);
      const subscribeMsg = JSON.stringify({
        header: {
          approval_key: approvalKey,
          custtype: 'P',
          tr_type: '1',
          'content-type': 'utf-8'
        },
        body: {
          input: {
            tr_id: 'HDFSCNT0', 
            tr_key: `DNAS${this.currentMarket}` 
          }
        }
      });
      this.ws?.send(subscribeMsg);
    });

    this.ws.on('message', (data: RawData) => {
      try {
        const text = data.toString('utf-8');
        if (text.startsWith('PINGPONG')) {
          this.ws?.send(text);
          return;
        }
        
        const parts = text.split('|');
        if (parts.length >= 4) {
          const tr_id = parts[1];
          if (tr_id === 'HDFSCNT0') {
            const dataFields = parts[3].split('^');
            const price = parseFloat(dataFields[11]);
            const ticker: KoreaInvestmentTickerData = {
              symbol: this.currentMarket,
              price: price,
              change24h: parseFloat(dataFields[14]),
              high24h: parseFloat(dataFields[22] || '0'),
              low24h: parseFloat(dataFields[23] || '0'),
              volume24h: parseFloat(dataFields[24] || '0'),
              timestamp: Date.now()
            };
            if (this.onTickerCallback) {
              this.onTickerCallback(ticker);
            }
          }
        }
      } catch (e) {
      }
    });

    this.ws.on('error', (err) => {
      console.error('[KI WS] Error:', err.message);
    });

    this.ws.on('close', () => {
      console.log('[KI WS] Connection closed. Retrying in 3s...');
      this.reconnectTimer = setTimeout(() => this.connectWs(approvalKey), 3000);
    });
  }

  public reconnect(appKey: string, appSecret: string) {
    console.log('[KI WS] 🔄 Reconnecting WebSocket feed...');
    this.unsubscribe();
    this.subscribeTicker(this.currentMarket, this.onTickerCallback!, appKey, appSecret);
  }

  public unsubscribe() {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.removeAllListeners();
      this.ws.close();
      this.ws = null;
    }
  }

  public async fetchTicker(market: string, appKey: string, appSecret: string): Promise<KoreaInvestmentTickerData | null> {
    const formattedMarket = KoreaInvestmentClient.formatMarket(market);
    try {
      const token = await this.getAccessToken(appKey, appSecret);
      const url = `${BASE_URL}/uapi/overseas-price/v1/quotations/price?AUTH=&EXCD=NAS&SYMB=${formattedMarket}`;
      
      const res = await this.fetchWithAuth(url, {
        headers: {
          'content-type': 'application/json',
          'appkey': appKey,
          'appsecret': appSecret,
          'tr_id': 'HHDFS76200200'
        }
      }, appKey, appSecret);
      const data = await res.json();
      if (data.rt_cd === '0' && data.output) {
        return {
          symbol: formattedMarket,
          price: parseFloat(data.output.last),
          change24h: parseFloat(data.output.rate),
          high24h: parseFloat(data.output.high),
          low24h: parseFloat(data.output.low),
          volume24h: parseFloat(data.output.tvol),
          timestamp: Date.now()
        };
      }
      return null;
    } catch {
      return null;
    }
  }

  public async executeOrder(
    appKey: string,
    appSecret: string,
    accountInfo: string,
    market: string,
    side: 'BUY' | 'SELL',
    amountOrPrice: { volume?: number; limitPrice?: number },
    identifier?: string
  ): Promise<{ success: boolean; orderId?: string; raw?: any; error?: string }> {
    if (!appKey || !appSecret || !accountInfo) {
      return { success: false, error: 'Missing Korea Investment Credentials or Account Number' };
    }

    const formattedMarket = KoreaInvestmentClient.formatMarket(market);
    
    const accParts = accountInfo.split('-');
    const CANO = accParts[0];
    const ACNT_PRDT_CD = accParts[1] || '01';

    try {
      const token = await this.getAccessToken(appKey, appSecret);
      
      const isBuy = side === 'BUY';
      const tr_id = isBuy ? 'JTTT1002U' : 'JTTT1006U'; 
      
      const ord_dvsn = amountOrPrice.limitPrice ? '00' : '01'; 

      const body = {
        CANO,
        ACNT_PRDT_CD,
        OVRS_EXCG_CD: 'NAS', 
        PDNO: formattedMarket,
        ORD_QTY: amountOrPrice.volume?.toString() || '0',
        OVRS_ORD_UNPR: ord_dvsn === '00' ? (amountOrPrice.limitPrice?.toString() || '0') : '0',
        ORD_SVR_DVSN_CD: '0', 
        ORD_DVSN: ord_dvsn
      };

      const res = await this.fetchWithAuth(`${BASE_URL}/uapi/overseas-stock/v1/trading/order`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'appkey': appKey,
          'appsecret': appSecret,
          'tr_id': tr_id
        },
        body: JSON.stringify(body)
      }, appKey, appSecret);

      const data = await res.json();
      if (data.rt_cd !== '0') {
        return { success: false, error: data.msg1 || 'KI order failed', raw: data };
      }

      return {
        success: true,
        orderId: data.output?.ODNO,
        raw: data
      };
    } catch (err: any) {
      throw new Error(`NETWORK_ERROR: ${err.message || 'Network error executing KI order'}`);
    }
  }

  public async getAccountBalance(appKey: string, appSecret: string, accountInfo: string): Promise<{
    success: boolean;
    balances?: Record<string, number>;
    avgBuyPrices?: Record<string, number>;
    error?: string;
  }> {
    if (!appKey || !appSecret || !accountInfo) {
      return { success: false, error: 'API 키 및 계좌번호를 모두 입력해 주세요.' };
    }
    
    const accParts = accountInfo.split('-');
    const CANO = accParts[0];
    const ACNT_PRDT_CD = accParts[1] || '01';

    try {
      const token = await this.getAccessToken(appKey, appSecret);
      
      const url = `${BASE_URL}/uapi/overseas-stock/v1/trading/inquire-balance?CANO=${CANO}&ACNT_PRDT_CD=${ACNT_PRDT_CD}&OVRS_EXCG_CD=NAS&TR_CRCY_CD=USD&CTX_AREA_FK200=&CTX_AREA_NK200=`;
      
      const res = await this.fetchWithAuth(url, {
        headers: {
          'content-type': 'application/json',
          'appkey': appKey,
          'appsecret': appSecret,
          'tr_id': 'JTTT3012R'
        }
      }, appKey, appSecret);
      
      const data = await res.json();
      if (data.rt_cd !== '0') {
        return { success: false, error: data.msg1 || 'Failed to fetch balance' };
      }

      const balanceMap: Record<string, number> = {};
      const avgPriceMap: Record<string, number> = {};
      
      if (data.output2) {
        balanceMap['USD'] = parseFloat(data.output2.frcr_evlu_amt2 || '0'); 
      }
      
      if (data.output1 && Array.isArray(data.output1)) {
        data.output1.forEach((item: any) => {
          const sym = item.ovrs_pdno;
          const qty = parseFloat(item.ovrs_cblc_qty);
          const avgPrice = parseFloat(item.pchs_avg_pric);
          if (qty > 0) {
            balanceMap[sym] = qty;
            if (avgPrice > 0) {
              avgPriceMap[sym] = avgPrice;
            }
          }
        });
      }

      return { success: true, balances: balanceMap, avgBuyPrices: avgPriceMap };
    } catch (err: any) {
      return { success: false, error: err.message || 'KI API 통신 실패' };
    }
  }

  
  public async getOpenOrders(appKey: string, appSecret: string, accountInfo: string): Promise<{ success: boolean; orders?: KoreaInvestmentOrderResponse[]; error?: string }> {
    return { success: true, orders: [] }; // Mock for now until KI provides robust unexecuted list API
  }

  public async getOrder(appKey: string, appSecret: string, accountInfo: string, uuid: string): Promise<{ success: boolean; order?: KoreaInvestmentOrderResponse; error?: string }> {
    return { success: false, error: 'getOrder by ODNO not fully implemented yet' };
  }
}
