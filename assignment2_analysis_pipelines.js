// ============================================================================
// BDMA Assignment 2 — Two Business Problems, Analysed With Queries
// Student: Bhanu Pratap Singh | Roll No.: 075071 | FORE School of Management
// Database: quickkart_bdma_a2 (QuickKart India Marketplace & Fulfillment, FY 2025-26)
// ============================================================================
// STEP 0 (Import cleaned collections via shell or MongoDB Compass):
//   mongoimport --db quickkart_bdma_a2 --collection customers --file data/cleaned/customers_clean.json --jsonArray --drop
//   mongoimport --db quickkart_bdma_a2 --collection sellers   --file data/cleaned/sellers_clean.json   --jsonArray --drop
//   mongoimport --db quickkart_bdma_a2 --collection orders    --file data/cleaned/orders_clean.json    --jsonArray --drop
//   mongoimport --db quickkart_bdma_a2 --collection shipments --file data/cleaned/shipments_clean.json --jsonArray --drop
//
// Execute: mongosh scripts/assignment2_analysis_pipelines.js
// ============================================================================

use("quickkart_bdma_a2");

// --- INDEXING FOR PIPELINE PERFORMANCE ---
db.customers.createIndex({ customer_id: 1 }, { unique: true });
db.sellers.createIndex({ seller_id: 1 }, { unique: true });
db.orders.createIndex({ order_id: 1 }, { unique: true });
db.orders.createIndex({ customer_id: 1, order_status: 1 });
db.shipments.createIndex({ shipment_id: 1 }, { unique: true });
db.shipments.createIndex({ delivery_status: 1, order_id: 1, seller_id: 1 });

// --- STEP 1: SOURCE RECONCILIATION CHECKS ---
print("\n=== SOURCE RECONCILIATION BASELINE ===");
print("Clean Orders:", db.orders.countDocuments({}));
print("Clean Shipments:", db.shipments.countDocuments({}));
printjson(db.shipments.aggregate([
  { $group: { _id: "$delivery_status", count: { $sum: 1 } } },
  { $sort: { count: -1 } }
]).toArray());

printjson(db.shipments.aggregate([
  { $match: { delivery_status: "Delivered" } },
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  { $group: { _id: null, delivered_orders: { $sum: 1 }, delivered_gmv_inr: { $sum: "$ord.payment.order_value_inr" } } }
]).toArray());

// ============================================================================
// PROBLEM 1: LAST-MILE SLA BREACH CONCENTRATION & RATING ASSOCIATION
// Stage Order Justification:
//   1. $match early on delivery_status = "Delivered" to minimize pipeline volume.
//   2. $lookup orders -> customers -> sellers to enrich destination city_tier & fulfillment_model.
//   3. $addFields computes date difference in days via $dateDiff (ISO strings cast via $dateFromString).
//   4. $group aggregates numerator (breached_shipments) and denominator (delivered_shipments).
//   5. $match enforces n >= 100 minimum sample threshold before ranking rates (SE <= 5.0 pp).
//   6. $project formats rates/gaps; $sort ranks worst-performing corridors first.
// ============================================================================
print("\n=== PROBLEM 1A: OVERALL SLA BREACH & RATING COMPARISON ===");
printjson(db.shipments.aggregate([
  { $match: { delivery_status: "Delivered" } },
  {
    $addFields: {
      delay_days: {
        $dateDiff: {
          startDate: { $dateFromString: { dateString: "$promised_delivery_date" } },
          endDate: { $dateFromString: { dateString: "$actual_delivery_date" } },
          unit: "day"
        }
      }
    }
  },
  { $addFields: { is_breached: { $gt: ["$delay_days", 0] } } },
  {
    $group: {
      _id: null,
      delivered_shipments: { $sum: 1 },
      breached_shipments: { $sum: { $cond: ["$is_breached", 1, 0] } },
      avg_delay_days_breached: { $avg: { $cond: ["$is_breached", "$delay_days", null] } },
      avg_rating_on_time: { $avg: { $cond: [{ $not: "$is_breached" }, "$customer_rating", null] } },
      avg_rating_breached: { $avg: { $cond: ["$is_breached", "$customer_rating", null] } }
    }
  },
  {
    $project: {
      _id: 0,
      delivered_shipments: 1,
      breached_shipments: 1,
      sla_breach_rate_pct: { $round: [{ $multiply: [{ $divide: ["$breached_shipments", "$delivered_shipments"] }, 100] }, 2] },
      avg_delay_days_breached: { $round: ["$avg_delay_days_breached", 2] },
      avg_rating_on_time: { $round: ["$avg_rating_on_time", 2] },
      avg_rating_breached: { $round: ["$avg_rating_breached", 2] }
    }
  }
]).toArray());

print("\n=== PROBLEM 1B: RANKED CORRIDORS (Fulfillment x City Tier x Carrier, n >= 100) ===");
printjson(db.shipments.aggregate([
  { $match: { delivery_status: "Delivered" } },
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  { $lookup: { from: "customers", localField: "ord.customer_id", foreignField: "customer_id", as: "cust" } },
  { $unwind: "$cust" },
  { $lookup: { from: "sellers", localField: "seller_id", foreignField: "seller_id", as: "slr" } },
  { $unwind: "$slr" },
  {
    $addFields: {
      delay_days: {
        $dateDiff: {
          startDate: { $dateFromString: { dateString: "$promised_delivery_date" } },
          endDate: { $dateFromString: { dateString: "$actual_delivery_date" } },
          unit: "day"
        }
      }
    }
  },
  { $addFields: { is_breached: { $gt: ["$delay_days", 0] } } },
  {
    $group: {
      _id: {
        fulfillment_model: "$slr.fulfillment_model",
        city_tier: "$cust.city_tier",
        carrier_partner: "$carrier_partner"
      },
      delivered_shipments: { $sum: 1 },
      breached_shipments: { $sum: { $cond: ["$is_breached", 1, 0] } },
      avg_delay_days_when_breached: { $avg: { $cond: ["$is_breached", "$delay_days", null] } },
      avg_rating_on_time: { $avg: { $cond: [{ $not: "$is_breached" }, "$customer_rating", null] } },
      avg_rating_breached: { $avg: { $cond: ["$is_breached", "$customer_rating", null] } }
    }
  },
  { $match: { delivered_shipments: { $gte: 100 } } },
  {
    $project: {
      _id: 0,
      fulfillment_model: "$_id.fulfillment_model",
      city_tier: "$_id.city_tier",
      carrier_partner: "$_id.carrier_partner",
      delivered_shipments: 1,
      breached_shipments: 1,
      sla_breach_rate_pct: { $round: [{ $multiply: [{ $divide: ["$breached_shipments", "$delivered_shipments"] }, 100] }, 2] },
      avg_delay_days_when_breached: { $round: ["$avg_delay_days_when_breached", 2] },
      avg_rating_on_time: { $round: ["$avg_rating_on_time", 2] },
      avg_rating_breached: { $round: ["$avg_rating_breached", 2] }
    }
  },
  { $sort: { sla_breach_rate_pct: -1 } }
]).toArray());

// ============================================================================
// PROBLEM 2A: SELLER GMV PARETO CONCENTRATION & HIGH-DEFECT RISK (n >= 50)
// ============================================================================
print("\n=== PROBLEM 2A: SELLER TIER GMV SHARE & DEFECT BENCHMARK ===");
printjson(db.shipments.aggregate([
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  { $lookup: { from: "sellers", localField: "seller_id", foreignField: "seller_id", as: "slr" } },
  { $unwind: "$slr" },
  {
    $group: {
      _id: "$slr.seller_tier",
      sellers_set: { $addToSet: "$seller_id" },
      total_shipments: { $sum: 1 },
      delivered_gmv_inr: {
        $sum: { $cond: [{ $eq: ["$delivery_status", "Delivered"] }, "$ord.payment.order_value_inr", 0] }
      },
      rto_shipments: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, 1, 0] } },
      late_dispatch_gt48h: { $sum: { $cond: [{ $gt: ["$dispatch_hours", 48] }, 1, 0] } }
    }
  },
  {
    $project: {
      _id: 0,
      seller_tier: "$_id",
      seller_count: { $size: "$sellers_set" },
      delivered_gmv_inr: 1,
      avg_rto_rate_pct: { $round: [{ $multiply: [{ $divide: ["$rto_shipments", "$total_shipments"] }, 100] }, 2] },
      avg_late_dispatch_pct: { $round: [{ $multiply: [{ $divide: ["$late_dispatch_gt48h", "$total_shipments"] }, 100] }, 2] }
    }
  },
  { $sort: { delivered_gmv_inr: -1 } }
]).toArray());

print("\n=== PROBLEM 2A-ii: TOP 10 SELLERS BY DELIVERED GMV (WITH DEFECT RATES) ===");
printjson(db.shipments.aggregate([
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  { $lookup: { from: "sellers", localField: "seller_id", foreignField: "seller_id", as: "slr" } },
  { $unwind: "$slr" },
  {
    $group: {
      _id: { seller_id: "$seller_id", seller_name: "$slr.seller_name", seller_tier: "$slr.seller_tier", fulfillment_model: "$slr.fulfillment_model" },
      total_shipments: { $sum: 1 },
      delivered_orders: { $sum: { $cond: [{ $eq: ["$delivery_status", "Delivered"] }, 1, 0] } },
      delivered_gmv_inr: { $sum: { $cond: [{ $eq: ["$delivery_status", "Delivered"] }, "$ord.payment.order_value_inr", 0] } },
      rto_shipments: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, 1, 0] } },
      late_dispatch_gt48h: { $sum: { $cond: [{ $gt: ["$dispatch_hours", 48] }, 1, 0] } }
    }
  },
  { $match: { total_shipments: { $gte: 50 } } },
  {
    $project: {
      _id: 0,
      seller_id: "$_id.seller_id",
      seller_name: "$_id.seller_name",
      seller_tier: "$_id.seller_tier",
      fulfillment_model: "$_id.fulfillment_model",
      total_shipments: 1,
      delivered_orders: 1,
      delivered_gmv_inr: 1,
      rto_rate_pct: { $round: [{ $multiply: [{ $divide: ["$rto_shipments", "$total_shipments"] }, 100] }, 2] },
      late_dispatch_gt48h_pct: { $round: [{ $multiply: [{ $divide: ["$late_dispatch_gt48h", "$total_shipments"] }, 100] }, 2] }
    }
  },
  { $sort: { delivered_gmv_inr: -1 } },
  { $limit: 10 }
]).toArray());

// ============================================================================
// PROBLEM 2B: PAYMENT METHOD & COD CATEGORY RTO LEAKAGE
// Denominator = Delivered + RTO_Returned (excluding Lost_In_Transit)
// ============================================================================
print("\n=== PROBLEM 2B-i: RTO RATE & DIRECT LOST FREIGHT BY PAYMENT METHOD ===");
printjson(db.shipments.aggregate([
  { $match: { delivery_status: { $in: ["Delivered", "RTO_Returned"] } } },
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  {
    $group: {
      _id: "$ord.payment.payment_method",
      terminal_shipments: { $sum: 1 },
      rto_shipments: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, 1, 0] } },
      direct_lost_freight_inr: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, "$ord.payment.freight_total_inr", 0] } },
      rto_gmv_returned_inr: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, "$ord.payment.order_value_inr", 0] } }
    }
  },
  {
    $project: {
      _id: 0,
      payment_method: "$_id",
      terminal_shipments: 1,
      rto_shipments: 1,
      rto_rate_pct: { $round: [{ $multiply: [{ $divide: ["$rto_shipments", "$terminal_shipments"] }, 100] }, 2] },
      direct_lost_freight_inr: 1,
      rto_gmv_returned_inr: 1
    }
  },
  { $sort: { rto_rate_pct: -1 } }
]).toArray());

print("\n=== PROBLEM 2B-ii: COD RTO RATE BY PRIMARY CATEGORY (n >= 100) ===");
printjson(db.shipments.aggregate([
  { $match: { delivery_status: { $in: ["Delivered", "RTO_Returned"] } } },
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "ord" } },
  { $unwind: "$ord" },
  { $match: { "ord.payment.payment_method": "COD" } },
  {
    $group: {
      _id: "$ord.primary_category",
      cod_terminal_shipments: { $sum: 1 },
      cod_rto_shipments: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, 1, 0] } },
      cod_lost_freight_inr: { $sum: { $cond: [{ $eq: ["$delivery_status", "RTO_Returned"] }, "$ord.payment.freight_total_inr", 0] } }
    }
  },
  { $match: { cod_terminal_shipments: { $gte: 100 } } },
  {
    $project: {
      _id: 0,
      category: "$_id",
      cod_terminal_shipments: 1,
      cod_rto_shipments: 1,
      cod_rto_rate_pct: { $round: [{ $multiply: [{ $divide: ["$cod_rto_shipments", "$cod_terminal_shipments"] }, 100] }, 2] },
      cod_lost_freight_inr: 1
    }
  },
  { $sort: { cod_rto_rate_pct: -1 } }
]).toArray());
