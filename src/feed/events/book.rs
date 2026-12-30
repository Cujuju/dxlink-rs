//! Order book and tape event structs.

use super::decode::define_event;

define_event! {
    /// Continuous trade tape event for an option under an underlying symbol.
    pub struct OptionSale ("OptionSale") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Event timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the event time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Trade exchange code.
        exchange_code: str => "exchangeCode",
        /// Trade price.
        price: f64 => "price",
        /// Trade size.
        size: f64 => "size",
        /// Bid price at the time of the sale.
        bid_price: f64 => "bidPrice",
        /// Ask price at the time of the sale.
        ask_price: f64 => "askPrice",
        /// Exchange sale condition codes.
        exchange_sale_conditions: str => "exchangeSaleConditions",
        /// Trade-through exempt flag.
        trade_through_exempt: str => "tradeThroughExempt",
        /// Aggressor side (`BUY`, `SELL`, `UNDEFINED`).
        aggressor_side: str => "aggressorSide",
        /// Whether the sale is a spread leg.
        spread_leg: bool => "spreadLeg",
        /// Whether the sale occurred in extended hours.
        extended_trading_hours: bool => "extendedTradingHours",
        /// Whether the sale is a valid tick.
        valid_tick: bool => "validTick",
        /// Sale record type (wire name `type`).
        sale_type: str => "type",
        /// Underlying price at the time of the sale.
        underlying_price: f64 => "underlyingPrice",
        /// Implied volatility at the time of the sale.
        volatility: f64 => "volatility",
        /// Option delta at the time of the sale.
        delta: f64 => "delta",
        /// Option contract symbol.
        option_symbol: str => "optionSymbol",
    }
}

define_event! {
    /// Continuous trade tape event.
    pub struct TimeAndSale ("TimeAndSale") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Event timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the event time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Trade exchange code.
        exchange_code: str => "exchangeCode",
        /// Trade price.
        price: f64 => "price",
        /// Trade size.
        size: f64 => "size",
        /// Bid price at the time of the sale.
        bid_price: f64 => "bidPrice",
        /// Ask price at the time of the sale.
        ask_price: f64 => "askPrice",
        /// Exchange sale condition codes.
        exchange_sale_conditions: str => "exchangeSaleConditions",
        /// Trade-through exempt flag.
        trade_through_exempt: str => "tradeThroughExempt",
        /// Aggressor side (`BUY`, `SELL`, `UNDEFINED`).
        aggressor_side: str => "aggressorSide",
        /// Whether the sale is a spread leg.
        spread_leg: bool => "spreadLeg",
        /// Whether the sale occurred in extended hours.
        extended_trading_hours: bool => "extendedTradingHours",
        /// Whether the sale is a valid tick.
        valid_tick: bool => "validTick",
        /// Sale record type (wire name `type`).
        sale_type: str => "type",
        /// Buying party identifier.
        buyer: str => "buyer",
        /// Selling party identifier.
        seller: str => "seller",
    }
}

define_event! {
    /// Market depth order entry.
    pub struct Order ("Order") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Order timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the order time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Order source identifier.
        source: str => "source",
        /// Order book action.
        action: str => "action",
        /// Action timestamp in epoch milliseconds.
        action_time: i64 => "actionTime",
        /// Order identifier.
        order_id: i64 => "orderId",
        /// Auxiliary order identifier.
        aux_order_id: i64 => "auxOrderId",
        /// Order limit price.
        price: f64 => "price",
        /// Order quantity.
        size: f64 => "size",
        /// Executed quantity.
        executed_size: f64 => "executedSize",
        /// Number of aggregated orders at this level.
        count: i64 => "count",
        /// Order exchange code.
        exchange_code: str => "exchangeCode",
        /// Order side (`BUY`, `SELL`, `UNDEFINED`). Read from `side`, or `orderSide` as in the published spec.
        order_side: str => "side" | "orderSide",
        /// Order scope (`COMPOSITE`, `REGIONAL`, `AGGREGATE`, `ORDER`).
        scope: str => "scope",
        /// Associated trade identifier.
        trade_id: i64 => "tradeId",
        /// Associated trade price.
        trade_price: f64 => "tradePrice",
        /// Associated trade size.
        trade_size: f64 => "tradeSize",
        /// Market maker identifier.
        market_maker: str => "marketMaker",
    }
}

define_event! {
    /// Market depth spread order entry.
    pub struct SpreadOrder ("SpreadOrder") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Order timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the order time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Order source identifier.
        source: str => "source",
        /// Order book action.
        action: str => "action",
        /// Action timestamp in epoch milliseconds.
        action_time: i64 => "actionTime",
        /// Order identifier.
        order_id: i64 => "orderId",
        /// Auxiliary order identifier.
        aux_order_id: i64 => "auxOrderId",
        /// Order limit price.
        price: f64 => "price",
        /// Order quantity.
        size: f64 => "size",
        /// Executed quantity.
        executed_size: f64 => "executedSize",
        /// Number of aggregated orders at this level.
        count: i64 => "count",
        /// Order exchange code.
        exchange_code: str => "exchangeCode",
        /// Order side (`BUY`, `SELL`, `UNDEFINED`). Read from `side`, or `orderSide` as in the published spec.
        order_side: str => "side" | "orderSide",
        /// Order scope (`COMPOSITE`, `REGIONAL`, `AGGREGATE`, `ORDER`).
        scope: str => "scope",
        /// Associated trade identifier.
        trade_id: i64 => "tradeId",
        /// Associated trade price.
        trade_price: f64 => "tradePrice",
        /// Associated trade size.
        trade_size: f64 => "tradeSize",
        /// Spread symbol.
        spread_symbol: str => "spreadSymbol",
    }
}

define_event! {
    /// Market depth order entry with iceberg analytics.
    pub struct AnalyticOrder ("AnalyticOrder") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Order timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the order time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Order source identifier.
        source: str => "source",
        /// Order book action.
        action: str => "action",
        /// Action timestamp in epoch milliseconds.
        action_time: i64 => "actionTime",
        /// Order identifier.
        order_id: i64 => "orderId",
        /// Auxiliary order identifier.
        aux_order_id: i64 => "auxOrderId",
        /// Order limit price.
        price: f64 => "price",
        /// Order quantity.
        size: f64 => "size",
        /// Executed quantity.
        executed_size: f64 => "executedSize",
        /// Number of aggregated orders at this level.
        count: i64 => "count",
        /// Order exchange code.
        exchange_code: str => "exchangeCode",
        /// Order side (`BUY`, `SELL`, `UNDEFINED`). Read from `side`, or `orderSide` as in the published spec.
        order_side: str => "side" | "orderSide",
        /// Order scope (`COMPOSITE`, `REGIONAL`, `AGGREGATE`, `ORDER`).
        scope: str => "scope",
        /// Associated trade identifier.
        trade_id: i64 => "tradeId",
        /// Associated trade price.
        trade_price: f64 => "tradePrice",
        /// Associated trade size.
        trade_size: f64 => "tradeSize",
        /// Market maker identifier.
        market_maker: str => "marketMaker",
        /// Iceberg peak size.
        iceberg_peak_size: f64 => "icebergPeakSize",
        /// Iceberg hidden size.
        iceberg_hidden_size: f64 => "icebergHiddenSize",
        /// Iceberg executed size.
        iceberg_executed_size: f64 => "icebergExecutedSize",
        /// Iceberg classification type.
        iceberg_type: str => "icebergType",
    }
}
