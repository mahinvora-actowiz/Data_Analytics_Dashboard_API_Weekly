import duckdb
import os
import sys
import requests
import re
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

from job_logger import set_stage, set_results, add_error

# ==========================================
# CONFIGURATION
# ==========================================
# today = datetime.now() - timedelta(days=0)
_base = datetime.strptime(os.getenv("PROCESS_DATE"), "%d-%m-%Y") if os.getenv("PROCESS_DATE") else datetime.now()
today = _base + timedelta(days=0)

yesterday = today - timedelta(days=1)

TODAY_STR = today.strftime("%Y%m%d")
YESTERDAY_STR = yesterday.strftime("%Y%m%d")
SLACK_DATE_STR = today.strftime("%Y-%m-%d")

PARQUET_DIR = os.getenv("PARQUET_DIR")
SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("FLIPKART_MONITOR_CHANNEL")

# ==========================================
# SLACK HELPER - TABLE FORMAT
# ==========================================
def send_slack_alert(alerts: list, summary: dict):
    if not SLACK_NOTIFICATION:
        print("ℹ️ Slack notification disabled.")
        return
    
    blocks = []
    
    # Header
    blocks.append({
        "type": "header",
        "text": {"type": "plain_text", "text": " *Flipkart Daily Monitoring Report*", "emoji": True}
    })
    
    # Date section
    blocks.append({
        "type": "context",
        "elements": [
            {"type": "mrkdwn", "text": f"📅 *Date:* {today.strftime('%d %b %Y')}\n*Comparison:*  {yesterday.strftime('%d %b %Y')}"}
        ]
    })
    
    blocks.append({"type": "divider"})
    # blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    
    # Overall Status
    # blocks.append({
    #     "type": "section",
    #     "text": {"type": "mrkdwn", "text": " *Overall Status*"}
    # })

    # blocks.append({"type": "divider"})
    # blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    
    # Define critical alert keywords based on the business rules
    critical_keywords = [
        "Product Count",
        "Total Coupon Count",
        "Discounted Products",
        "Platform Fee",
        "Discount on MRP",
        "Coupon Descriptions",
        "Price Variation",
        "Avg Discount %",
        "Products with Coupons"
    ]
    
    def is_critical(alert):
        return any(keyword in alert for keyword in critical_keywords)

    def get_alert_category(alert):
        if "Product Count" in alert:
            return "Product Count"
        elif "Total Coupon Count" in alert:
            return "Total Coupon Count"
        elif "Discounted Products" in alert:
            return "Discounted Products"
        elif "Platform Fee" in alert:
            return "Platform Fee"
        elif "Discount on MRP" in alert:
            return "Discount on MRP"
        elif "Price Variation" in alert:
            return "Price Variation"
        elif "Avg Discount %" in alert:
            return "Avg Discount %"
        elif "Coupon Descriptions" in alert:
            return "Coupon Descriptions"
        elif "Products with Coupons" in alert:  # <--- CHANGED from "Lost Coupons"
            return "Products with Coupons"  
        else:
            return "Other"

    # Count unique categories instead of individual alert lines
    critical_categories = set()
    medium_categories = set()
    
    for alert in alerts:
        if is_critical(alert):
            critical_categories.add(get_alert_category(alert))
        else:
            medium_categories.add(get_alert_category(alert))
            
    critical_count = len(critical_categories)
    medium_count = len(medium_categories)
    
    blocks.append({
        "type": "section",
        "text": {"type": "mrkdwn", "text": f"🔴 *Critical Alerts:* {critical_count}"}
    })
    
    # blocks.append({"type": "divider"})
    # blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    
    # ==========================================
    # CRITICAL FINDINGS SECTION
    # ==========================================
    if critical_count > 0:
        # blocks.append({
        #     "type": "section",
        #     "text": {"type": "mrkdwn", "text": "🔴 *Critical Findings*"}
        # })
        blocks.append({"type": "divider"})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
        
        # 1. Product Count Alert (±10%)
        product_alerts = [a for a in alerts if is_critical(a) and "Product Count" in a]
        if product_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " *Product Count Variation (±10%)*"}})
            for alert in product_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Investigate data ingestion pipeline for missing or duplicate records."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 2. Total Coupon Count Alert (±10%)
        coupon_total_alerts = [a for a in alerts if is_critical(a) and "Total Coupon Count" in a]
        if coupon_total_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "️ *Total Coupon Count Variation (±10%)*"}})
            for alert in coupon_total_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Verify coupon data extraction and application logic."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 3. Discounted Products Alert (±10%)
        discount_alerts = [a for a in alerts if is_critical(a) and "Discounted Products" in a]
        if discount_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "️ *Discounted Products Variation (±10%)*"}})
            for alert in discount_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Check for changes in discount eligibility or data parsing."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 4. Platform Fee Changes (±5%)
        fee_alerts = [a for a in alerts if is_critical(a) and "Platform Fee" in a]
        if fee_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "💳 *Platform Fee Changes (±5%)*"}})
            for alert in fee_alerts:
                count_match = re.search(r'(\d+(?:,\d+)*)', alert)
                count = count_match.group(1) if count_match else "0"
                total_products = summary.get('Product Count', {}).get('today', '0').replace(',', '')
                try:
                    impact = (int(count.replace(',', '')) / int(total_products)) * 100 if int(total_products) > 0 else 0
                except:
                    impact = 0
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {count} products affected\n• Impact: {impact:.2f}% of catalog\n• Recommendation: Check platform fee policy updates or seller-level changes."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 5. Discount on MRP Changes (±5%)
        discount_mrp_alerts = [a for a in alerts if is_critical(a) and "Discount on MRP" in a]
        if discount_mrp_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " *Discount on MRP Changes (±5%)*"}})
            for alert in discount_mrp_alerts:
                count_match = re.search(r'(\d+(?:,\d+)*)', alert)
                count = count_match.group(1) if count_match else "0"
                total_products = summary.get('Product Count', {}).get('today', '0').replace(',', '')
                try:
                    impact = (int(count.replace(',', '')) / int(total_products)) * 100 if int(total_products) > 0 else 0
                except:
                    impact = 0
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {count} products affected\n• Impact: {impact:.2f}% of catalog\n• Recommendation: Verify discount strategy changes or MRP adjustments."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 8. Price Changes (±10%)
        price_alerts = [a for a in alerts if is_critical(a) and "Price Variation" in a]
        if price_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "💰 *Price Changes (±10%)*"}})
            for alert in price_alerts:
                count_match = re.search(r'(\d+(?:,\d+)*)', alert)
                count = count_match.group(1) if count_match else "0"
                total_products = summary.get('Product Count', {}).get('today', '0').replace(',', '')
                try:
                    impact = (int(count.replace(',', '')) / int(total_products)) * 100 if int(total_products) > 0 else 0
                except:
                    impact = 0
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {count} products changed price\n• Impact: {impact:.2f}% of the total catalog\n• Recommendation: Verify whether this is due to sale events or pricing updates."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 9. MRP by Discount Variation (±5%)
        mrp_alerts = [a for a in alerts if is_critical(a) and "Avg Discount %" in a]
        if mrp_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "📉 *MRP by Discount Variation (±5%)*"}})
            for alert in mrp_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Audit MRP and discount fields for data integrity."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 7. Coupon Description Analysis (±5%) - AGGREGATE TOTAL ONLY
        coupon_desc_alerts = [a for a in alerts if is_critical(a) and "Coupon Descriptions" in a]
        if coupon_desc_alerts:
            blocks.append({
                "type": "section",
                "text": {"type": "mrkdwn", "text": " *Coupon Description Variations (±5%)*"}
            })
            for alert in coupon_desc_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Review coupon strategy and application patterns."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

        # 10. Products with Coupons Difference
        coupon_products_alerts = [a for a in alerts if is_critical(a) and "Products with Coupons" in a]
        if coupon_products_alerts:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "🎟️ *Products with Coupons Difference*"}})
            for alert in coupon_products_alerts:
                blocks.append({
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": f"• {alert.replace('*', '')}\n• Recommendation: Investigate if coupons expired or were intentionally removed/added to the catalog."}
                })
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space

    # ==========================================
    # MEDIUM / OTHER ALERTS SECTION
    # ==========================================
    medium_alerts_list = [a for a in alerts if not is_critical(a)]
    if medium_alerts_list:
        blocks.append({"type": "divider"})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": "📊 *Other Metric Variations*"}
        })
        for alert in medium_alerts_list:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"• {alert}"}})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    
    # ==========================================
    # METRICS SUMMARY (Compact List Format)
    # ==========================================
    # blocks.append({"type": "divider"})
    # blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    # blocks.append({
    #     "type": "section",
    #     "text": {"type": "mrkdwn", "text": "*📈 Metrics Summary*"}
    # })
    # blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    
    # for key, val in summary.items():
    #     if val['today'] == 'N/A':
    #         continue
        
    #     metric_name = key[:45] if len(key) > 45 else key
        
    #     if val['change'] is None or val['change'] == "N/A":
    #         change_str = "N/A"
    #         change_emoji = ""
    #     else:
    #         change_emoji = "🔺" if val['change'] > 0 else ("🔻" if val['change'] < 0 else "️")
    #         change_str = f"{abs(val['change']):.2f}%"
        
    #     blocks.append({
    #         "type": "section",
    #         "text": {"type": "mrkdwn", "text": f"• *{metric_name}*\n  Yesterday: `{val['yest']}` | Today: `{val['today']}` | Change: `{change_str}` {change_emoji}"}
    #     })
    
    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": " "}}) # 1 line space
    blocks.append({"type": "divider"})
    blocks.append({
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": f"Generated: {datetime.now().strftime('%Y-%m-%d')}  •  🔧 Flipkart Data Monitor"}]
    })
    
    payload = {"channel": SLACK_CHANNEL, "blocks": blocks}
    
    try:
        response = requests.post(
            "https://slack.com/api/chat.postMessage",
            json=payload,
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            timeout=10
        )
        result = response.json()
        if not result.get("ok"):
            print(f"️ Slack API Error: {result.get('error')}")
        else:
            print("✅ Slack alert sent successfully.")
    except Exception as e:
        print(f" Slack Notification Error: {e}")


# ==========================================
# MONITORING LOGIC
# ==========================================
def calculate_percentage_change(today_val, yest_val):
    today_val = float(today_val or 0)
    yest_val = float(yest_val or 0)
    if yest_val == 0:
        return 100.0 if today_val != 0 else 0.0
    return ((today_val - yest_val) / abs(yest_val)) * 100

def run_monitoring():
    print("\n" + "="*80)
    print(f" FLIPKART PARQUET MONITORING: {TODAY_STR} vs {YESTERDAY_STR}")
    print("="*80)

    set_stage("monitor: comparing today vs yesterday")
    
    today_parquet = os.path.join(PARQUET_DIR, f"{TODAY_STR}.parquet")
    yest_parquet = os.path.join(PARQUET_DIR, f"{YESTERDAY_STR}.parquet")
    
    if not os.path.exists(today_parquet) or not os.path.exists(yest_parquet):
        print("❌ Parquet files not found for today or yesterday.")
        sys.exit(1)

    con = duckdb.connect()
    con.execute("SET threads=8")
    con.execute("SET memory_limit='8GB'")

    alerts = []
    summary = {}

    # 1. AGGREGATE METRICS (Filtered: Price > 0 only)
    agg_query = f"""
        SELECT 
            'today' as period,
            COUNT(*) as total_products,
            SUM(COALESCE(TRY_CAST(json_extract_string(user_coupon, '$."Number of coupons applied"') AS BIGINT), 0)) as total_coupon_count,
            SUM(CASE WHEN COALESCE(TRY_CAST(discount_on_mrp AS DOUBLE), 0) > 0 THEN 1 ELSE 0 END) as discounted_products_count,
            AVG(CASE WHEN COALESCE(TRY_CAST(maximum_retail_price AS DOUBLE), 0) > 0 THEN (COALESCE(TRY_CAST(discount_on_mrp AS DOUBLE), 0) / TRY_CAST(maximum_retail_price AS DOUBLE)) * 100 ELSE 0 END) as avg_discount_pct
        FROM read_parquet('{today_parquet}')
        WHERE TRY_CAST(product_price AS DOUBLE) > 0
        UNION ALL
        SELECT 
            'yesterday' as period,
            COUNT(*) as total_products,
            SUM(COALESCE(TRY_CAST(json_extract_string(user_coupon, '$."Number of coupons applied"') AS BIGINT), 0)) as total_coupon_count,
            SUM(CASE WHEN COALESCE(TRY_CAST(discount_on_mrp AS DOUBLE), 0) > 0 THEN 1 ELSE 0 END) as discounted_products_count,
            AVG(CASE WHEN COALESCE(TRY_CAST(maximum_retail_price AS DOUBLE), 0) > 0 THEN (COALESCE(TRY_CAST(discount_on_mrp AS DOUBLE), 0) / TRY_CAST(maximum_retail_price AS DOUBLE)) * 100 ELSE 0 END) as avg_discount_pct
        FROM read_parquet('{yest_parquet}')
        WHERE TRY_CAST(product_price AS DOUBLE) > 0
    """
    
    agg_results = con.execute(agg_query).fetchall()
    today_agg = {desc[0]: val for desc, val in zip(con.description, agg_results[0])}
    yest_agg = {desc[0]: val for desc, val in zip(con.description, agg_results[1])}

    def check_metric(name, today_val, yest_val, threshold, alert_msg_fmt):
        change = calculate_percentage_change(today_val, yest_val)
        summary[name] = {
            "today": f"{today_val:,.0f}" if isinstance(today_val, (int, float)) else str(today_val),
            "yest": f"{yest_val:,.0f}" if isinstance(yest_val, (int, float)) else str(yest_val),
            "change": change
        }
        
        if abs(change) >= threshold:
            alerts.append(f"*{name}*: " + alert_msg_fmt.format(change=change, today=today_val, yest=yest_val))

    # --- RUN ALERT RULES ---
    # Rule 1: Product Count Alert – 10%
    check_metric("Product Count", today_agg['total_products'], yest_agg['total_products'], 10.0, "Variation of {change:+.2f}% (Today: {today:,}, Yesterday: {yest:,})")
    
    # Rule 2: Coupon Alert – 10%
    check_metric("Total Coupon Count", today_agg['total_coupon_count'], yest_agg['total_coupon_count'], 10.0, "Variation of {change:+.2f}% (Today: {today:,}, Yesterday: {yest:,})")
    
    # Rule 3: Product Discount Alert – 10%
    check_metric("Discounted Products", today_agg['discounted_products_count'], yest_agg['discounted_products_count'], 10.0, "Variation of {change:+.2f}% (Today: {today:,}, Yesterday: {yest:,})")
    
    # Rule 9: MRP by Discount – 5%
    check_metric("Avg Discount % (of MRP)", today_agg['avg_discount_pct'], yest_agg['avg_discount_pct'], 5.0, "Variation of {change:+.2f}% (Today: {today:.2f}%, Yesterday: {yest:.2f}%)")

    # ==========================================
    # RULE 4: Platform Fees Alert – Per Product ±5% Variation (Filtered: Price > 0)
    # ==========================================
    platform_fee_variation_query = f"""
        SELECT COUNT(*) AS variation_count
        FROM read_parquet('{today_parquet}') t
        JOIN read_parquet('{yest_parquet}') y 
          ON t.product_id = y.product_id
        WHERE TRY_CAST(t.product_price AS DOUBLE) > 0 
          AND TRY_CAST(y.product_price AS DOUBLE) > 0
          AND (
              COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0) = 0 AND COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0) != 0
              OR 
              COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0) != 0 AND 
              ABS((COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0) - COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)) / COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)) > 0.05
          )
    """
    
    fee_variation_count = con.execute(platform_fee_variation_query).fetchone()[0]
    summary["Platform Fee Variations (±5%)"] = {"today": f"{fee_variation_count:,}", "yest": "N/A", "change": None}
    if fee_variation_count > 0:
        alerts.append(f"*Platform Fee Variation*: {fee_variation_count:,} products have a platform fee change of ±5% or more compared to yesterday.")

    # ==========================================
    # NEW RULE: Discount on MRP Changes – Per Product ±5% Variation (Filtered: Price > 0)
    # ==========================================
    discount_mrp_variation_query = f"""
        SELECT COUNT(*) AS variation_count
        FROM read_parquet('{today_parquet}') t
        JOIN read_parquet('{yest_parquet}') y 
          ON t.product_id = y.product_id
        WHERE TRY_CAST(t.product_price AS DOUBLE) > 0 
          AND TRY_CAST(y.product_price AS DOUBLE) > 0
          AND (
              COALESCE(TRY_CAST(y.discount_on_mrp AS DOUBLE), 0) = 0 AND COALESCE(TRY_CAST(t.discount_on_mrp AS DOUBLE), 0) != 0
              OR 
              COALESCE(TRY_CAST(y.discount_on_mrp AS DOUBLE), 0) != 0 AND 
              ABS((COALESCE(TRY_CAST(t.discount_on_mrp AS DOUBLE), 0) - COALESCE(TRY_CAST(y.discount_on_mrp AS DOUBLE), 0)) / COALESCE(TRY_CAST(y.discount_on_mrp AS DOUBLE), 0)) > 0.05
          )
    """
    
    discount_mrp_variation_count = con.execute(discount_mrp_variation_query).fetchone()[0]
    summary["Discount on MRP Variations (±5%)"] = {"today": f"{discount_mrp_variation_count:,}", "yest": "N/A", "change": None}
    if discount_mrp_variation_count > 0:
        alerts.append(f"*Discount on MRP Variation*: {discount_mrp_variation_count:,} products have a discount on MRP change of ±5% or more compared to yesterday.")

    # ==========================================
    # RULE 8: Price Comparison (Today vs Yesterday) – ±10% Per Product (Filtered: Price > 0)
    # ==========================================
    price_variation_query = f"""
        SELECT COUNT(*) AS variation_count
        FROM read_parquet('{today_parquet}') t
        JOIN read_parquet('{yest_parquet}') y 
          ON t.product_id = y.product_id
        WHERE TRY_CAST(t.product_price AS DOUBLE) > 0 
          AND TRY_CAST(y.product_price AS DOUBLE) > 0
          AND ABS((COALESCE(TRY_CAST(t.product_price AS DOUBLE), 0) - COALESCE(TRY_CAST(y.product_price AS DOUBLE), 0)) / COALESCE(TRY_CAST(y.product_price AS DOUBLE), 0)) > 0.10
    """
    
    price_variation_count = con.execute(price_variation_query).fetchone()[0]
    summary["Price Variations (±10%)"] = {"today": f"{price_variation_count:,}", "yest": "N/A", "change": None}
    if price_variation_count > 0:
        alerts.append(f"*Price Variation*: {price_variation_count:,} products have a price change of ±10% or more compared to yesterday.")

    # ==========================================
    # RULE 7: Coupon Description Analysis – 5% (TOTAL ONLY)
    # ==========================================
    coupon_query = """
        SELECT 
            json_extract_string(value, '$.title') AS coupon_desc,
            COUNT(*) AS cnt
        FROM read_parquet('{path}'),
        LATERAL json_each(CAST(user_coupon AS JSON))
        WHERE TRY_CAST(product_price AS DOUBLE) > 0
          AND user_coupon IS NOT NULL 
          AND key LIKE 'Coupons_%'
          AND json_extract_string(value, '$.title') IS NOT NULL
          AND TRIM(json_extract_string(value, '$.title')) != ''
        GROUP BY coupon_desc
        ORDER BY cnt DESC
    """
    
    today_coupons = {row[0]: row[1] for row in con.execute(coupon_query.format(path=today_parquet)).fetchall()}
    yest_coupons = {row[0]: row[1] for row in con.execute(coupon_query.format(path=yest_parquet)).fetchall()}
    
    all_descs = set(today_coupons.keys()).union(set(yest_coupons.keys()))
    
    # Count total variations (both increase and decrease)
    total_varied = 0
    
    for desc in all_descs:
        t_cnt = today_coupons.get(desc, 0)
        y_cnt = yest_coupons.get(desc, 0)
        change = calculate_percentage_change(t_cnt, y_cnt)
        
        # Changed from abs(change) >= 5.0 to explicit +/- 5%
        if change >= 5.0 or change <= -5.0:
            total_varied += 1
    
    # Add single aggregate alert if there are variations
    if total_varied > 0:
        alerts.append(f"*Coupon Descriptions*: {total_varied} coupon descriptions had ±5% variation")

    summary["Coupon Descriptions Analyzed"] = {
        "today": f"{len(today_coupons)} unique",
        "yest": f"{len(yest_coupons)} unique",
        "change": calculate_percentage_change(len(today_coupons), len(yest_coupons)) 
    }

    # ==========================================
    # NEW RULE: Products with Coupons Difference (Yesterday - Today)
    # ==========================================
    coupon_products_query = f"""
        SELECT 
            (SELECT COUNT(*) FROM read_parquet('{yest_parquet}') 
             WHERE TRY_CAST(product_price AS DOUBLE) > 0 
             AND COALESCE(TRY_CAST(json_extract_string(user_coupon, '$."Number of coupons applied"') AS BIGINT), 0) > 0) as yest_count,
            (SELECT COUNT(*) FROM read_parquet('{today_parquet}') 
             WHERE TRY_CAST(product_price AS DOUBLE) > 0 
             AND COALESCE(TRY_CAST(json_extract_string(user_coupon, '$."Number of coupons applied"') AS BIGINT), 0) > 0) as today_count
    """
    
    yest_count, today_count = con.execute(coupon_products_query).fetchone()
    diff_count = yest_count - today_count
    
    summary["Products with Coupons"] = {
        "today": f"{today_count:,}", 
        "yest": f"{yest_count:,}", 
        "change": calculate_percentage_change(today_count, yest_count)
    }
    
    # Alert if there is any difference (positive or negative)
    if diff_count != 0:
        alerts.append(f"*Products with Coupons*: Difference of {diff_count:,} products.")

    con.close()

    print(f"\n📊 Generated {len(alerts)} alerts.")
    set_results({"monitor_alerts": len(alerts), "product_count": int(today_agg['total_products'])})
    send_slack_alert(alerts, summary)

# ==========================================
# MAIN EXECUTION
# ==========================================
if __name__ == "__main__":
    try:
        run_monitoring()
    except KeyboardInterrupt:
        print("\n\n️ Monitoring terminated by user (Ctrl+C).")
        sys.exit(1)
    except Exception as e:
        add_error(f"monitor: {e}")
        print(f"\n❌ Monitoring Failed: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)