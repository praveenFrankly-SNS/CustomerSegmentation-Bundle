import os
import datetime

def generate_evaluation_report(metrics: dict, stats: list, centroids: list, labels: dict, output_dir: str = "reports") -> str:
    """
    Generates a Markdown (.md) and HTML (.html) evaluation report for K-Means clustering.
    """
    os.makedirs(output_dir, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    # ── 1. Format Markdown Report ─────────────────────────────────────
    md_content = f"""# Customer Segmentation Evaluation Report
*Generated on {timestamp}*

## 1. Clustering Quality Metrics
These metrics evaluate the mathematical separation and compactness of the clusters.

| Metric | Value | Interpretation |
| :--- | :--- | :--- |
| **Silhouette Score** | `{metrics.get('silhouette_score', 0.0):.4f}` | Score close to 1 indicates well-separated clusters. |
| **Davies-Bouldin Index** | `{metrics.get('davies_bouldin_index', 0.0):.4f}` | Lower values indicate better clustering (minimum is 0). |
| **Inertia (WCSS)** | `{metrics.get('inertia', 0.0):,.2f}` | Within-cluster sum of squared distances. |

---

## 2. Segment Profiles
Aggregated feature averages per customer segment.

| Cluster ID | Segment Name | Customer Count | Avg Spend (₹) | Avg Frequency | Avg Recency (Days) | Avg Loyalty Points |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
"""
    for row in stats:
        md_content += f"| {row['cluster_id']} | **{row['cluster_name']}** | {row['customer_count']:,} | {row['avg_spend']:.2f} | {row['avg_frequency']:.2f} | {row['avg_recency']:.1f} | {row['avg_loyalty_points']:,} |\n"
        
    md_content += """
---

## 3. Segment Characteristics & Action Plan
Dynamic strategy guidelines based on cluster characteristics.

### 🌟 VIP / High Value
* **Behavior:** Highest spend, high purchase frequency, and active engagement.
* **Action:** Direct premium rewards, early access to new product launches, and exclusive loyalty tier benefits.

### 📈 Loyal Regulars
* **Behavior:** Moderate-to-high spend, consistent purchases, stable tenure.
* **Action:** Cross-sell products, offer bundle promotions, and incentivize them to reach the VIP tier.

### ⚠️ At-Risk / Lapsing
* **Behavior:** High recency (long time since last purchase) but historically moderate spend.
* **Action:** Retarget with time-sensitive win-back coupon offers, email reactivation campaigns, or feedback surveys.

### 🌱 New Customers
* **Behavior:** Short tenure, low-to-moderate spend, active.
* **Action:** Send welcome journey discount offers, onboarding educational content, and fast-track loyalty points.

### 🏷️ Price Sensitive / Occasional
* **Behavior:** Lower average order value, purchase mostly during sales campaigns.
* **Action:** Push flash sales, BOGO offers, or clearance promotions.
"""
    md_path = os.path.join(output_dir, "customer_segmentation_report.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(md_content)
        
    # ── 2. Format HTML Report (WOW Visual Aesthetics) ────────────────
    html_stats_rows = ""
    for row in stats:
        html_stats_rows += f"""
        <tr>
            <td class="center font-bold">{row['cluster_id']}</td>
            <td><span class="badge badge-{row['cluster_id']}">{row['cluster_name']}</span></td>
            <td class="right">{row['customer_count']:,}</td>
            <td class="right">₹{row['avg_spend']:,.2f}</td>
            <td class="right">{row['avg_frequency']:.2f}</td>
            <td class="right">{row['avg_recency']:.1f}</td>
            <td class="right">{row['avg_loyalty_points']:,}</td>
        </tr>
        """
        
    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Customer Segmentation Evaluation Report</title>
    <link href="https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;800&family=Plus+Jakarta+Sans:wght@300;400;500;700&display=swap" rel="stylesheet">
    <style>
        :root {{
            --bg-color: #0f172a;
            --panel-bg: #1e293b;
            --text-color: #f1f5f9;
            --text-muted: #94a3b8;
            --primary: #6366f1;
            --primary-glow: rgba(99, 102, 241, 0.15);
            --success: #10b981;
            --warning: #f59e0b;
            --danger: #ef4444;
            --border: #334155;
            --font-family: 'Plus Jakarta Sans', sans-serif;
            --title-font: 'Outfit', sans-serif;
        }}
        
        * {{
            box-sizing: border-box;
            margin: 0;
            padding: 0;
        }}
        
        body {{
            background-color: var(--bg-color);
            color: var(--text-color);
            font-family: var(--font-family);
            line-height: 1.6;
            padding: 2.5rem;
        }}
        
        .container {{
            max-width: 1100px;
            margin: 0 auto;
        }}
        
        header {{
            margin-bottom: 2.5rem;
            border-bottom: 1px solid var(--border);
            padding-bottom: 1.5rem;
        }}
        
        h1 {{
            font-family: var(--title-font);
            font-size: 2.5rem;
            font-weight: 800;
            background: linear-gradient(135deg, #a5b4fc 0%, #6366f1 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            margin-bottom: 0.5rem;
        }}
        
        .meta {{
            color: var(--text-muted);
            font-size: 0.9rem;
        }}
        
        .grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 1.5rem;
            margin-bottom: 2.5rem;
        }}
        
        .card {{
            background-color: var(--panel-bg);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 1.5rem;
            box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1), 0 2px 4px -2px rgba(0, 0, 0, 0.1);
        }}
        
        .card-title {{
            font-family: var(--title-font);
            font-size: 1.1rem;
            color: var(--text-muted);
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            margin-bottom: 0.75rem;
        }}
        
        .card-value {{
            font-size: 2rem;
            font-weight: 700;
            color: #ffffff;
            margin-bottom: 0.5rem;
        }}
        
        .card-desc {{
            font-size: 0.85rem;
            color: var(--text-muted);
        }}
        
        section {{
            margin-bottom: 3rem;
        }}
        
        h2 {{
            font-family: var(--title-font);
            font-size: 1.6rem;
            font-weight: 600;
            margin-bottom: 1.25rem;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }}
        
        h2::before {{
            content: "";
            display: inline-block;
            width: 4px;
            height: 1.25rem;
            background-color: var(--primary);
            border-radius: 2px;
        }}
        
        table {{
            width: 100%;
            border-collapse: collapse;
            background-color: var(--panel-bg);
            border: 1px solid var(--border);
            border-radius: 8px;
            overflow: hidden;
            margin-bottom: 1.5rem;
        }}
        
        th, td {{
            padding: 1rem 1.25rem;
            text-align: left;
            border-bottom: 1px solid var(--border);
        }}
        
        th {{
            background-color: rgba(99, 102, 241, 0.08);
            font-weight: 600;
            color: #ffffff;
            font-family: var(--title-font);
        }}
        
        tr:last-child td {{
            border-bottom: none;
        }}
        
        .center {{ text-align: center; }}
        .right {{ text-align: right; }}
        .font-bold {{ font-weight: 700; }}
        
        .badge {{
            display: inline-block;
            padding: 0.25rem 0.75rem;
            border-radius: 9999px;
            font-size: 0.8rem;
            font-weight: 600;
            background-color: rgba(99, 102, 241, 0.15);
            color: #a5b4fc;
            border: 1px solid rgba(99, 102, 241, 0.3);
        }}
        
        .badge-0 {{ background-color: rgba(16, 185, 129, 0.15); color: #34d399; border-color: rgba(16, 185, 129, 0.3); }}
        .badge-1 {{ background-color: rgba(99, 102, 241, 0.15); color: #a5b4fc; border-color: rgba(99, 102, 241, 0.3); }}
        .badge-2 {{ background-color: rgba(245, 158, 11, 0.15); color: #fbbf24; border-color: rgba(245, 158, 11, 0.3); }}
        .badge-3 {{ background-color: rgba(239, 68, 68, 0.15); color: #f87171; border-color: rgba(239, 68, 68, 0.3); }}
        
        .strategy-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
            gap: 1.5rem;
        }}
        
        .strategy-card {{
            background-color: var(--panel-bg);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 1.5rem;
        }}
        
        .strategy-header {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 1rem;
            border-bottom: 1px solid var(--border);
            padding-bottom: 0.5rem;
        }}
        
        .strategy-title {{
            font-family: var(--title-font);
            font-size: 1.25rem;
            font-weight: 600;
        }}
        
        .strategy-body p {{
            margin-bottom: 0.75rem;
            font-size: 0.95rem;
        }}
        
        .strategy-action {{
            background-color: rgba(99, 102, 241, 0.08);
            border-left: 3px solid var(--primary);
            padding: 0.75rem 1rem;
            border-radius: 0 8px 8px 0;
            font-size: 0.9rem;
            margin-top: 1rem;
        }}
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>Customer Segmentation Report</h1>
            <div class="meta">Clustering Evaluation & Analysis Summary &bull; Generated: {timestamp}</div>
        </header>
        
        <section>
            <h2>Clustering Quality Metrics</h2>
            <div class="grid">
                <div class="card">
                    <div class="card-title">Silhouette Score</div>
                    <div class="card-value">{metrics.get('silhouette_score', 0.0):.4f}</div>
                    <div class="card-desc">Evaluates separation between clusters. Closer to 1 is better.</div>
                </div>
                <div class="card">
                    <div class="card-title">Davies-Bouldin Index</div>
                    <div class="card-value">{metrics.get('davies_bouldin_index', 0.0):.4f}</div>
                    <div class="card-desc">Measures similarity of clusters. Lower score (closer to 0) is better.</div>
                </div>
                <div class="card">
                    <div class="card-title">Inertia (WCSS)</div>
                    <div class="card-value">{metrics.get('inertia', 0.0):,.1f}</div>
                    <div class="card-desc">Sum of squared distances of samples to their closest cluster center.</div>
                </div>
            </div>
        </section>
        
        <section>
            <h2>Segment Profiles</h2>
            <table>
                <thead>
                    <tr>
                        <th class="center" style="width: 100px;">Cluster ID</th>
                        <th>Segment Name</th>
                        <th class="right">Customer Count</th>
                        <th class="right">Avg Spend</th>
                        <th class="right">Avg Frequency</th>
                        <th class="right">Avg Recency (Days)</th>
                        <th class="right">Avg Loyalty Points</th>
                    </tr>
                </thead>
                <tbody>
                    {html_stats_rows}
                </tbody>
            </table>
        </section>
        
        <section>
            <h2>Actionable Segment Strategy</h2>
            <div class="strategy-grid">
                <div class="strategy-card">
                    <div class="strategy-header">
                        <span class="strategy-title" style="color: #34d399;">🌟 VIP / High Value</span>
                    </div>
                    <div class="strategy-body">
                        <p><strong>Behavior:</strong> Highest spenders with strong loyalty program engagement and low recency days.</p>
                        <div class="strategy-action">
                            <strong>Action Plan:</strong> Direct premium rewards, early access to new collections, and personal concierge services.
                        </div>
                    </div>
                </div>
                
                <div class="strategy-card">
                    <div class="strategy-header">
                        <span class="strategy-title" style="color: #a5b4fc;">📈 Loyal Regulars</span>
                    </div>
                    <div class="strategy-body">
                        <p><strong>Behavior:</strong> Customers with steady, recurring transaction patterns and moderate-to-high loyalty point balances.</p>
                        <div class="strategy-action">
                            <strong>Action Plan:</strong> Recommend cross-selling options, cross-category discounts, and upgrade incentives to VIP.
                        </div>
                    </div>
                </div>
                
                <div class="strategy-card">
                    <div class="strategy-header">
                        <span class="strategy-title" style="color: #fbbf24;">⚠️ At-Risk / Lapsing</span>
                    </div>
                    <div class="strategy-body">
                        <p><strong>Behavior:</strong> Historically good spenders who have not placed an order in a long period (high recency days).</p>
                        <div class="strategy-action">
                            <strong>Action Plan:</strong> Execute targeted reactivation emails, offer specialized churn-prevention coupons, and request feedback.
                        </div>
                    </div>
                </div>
                
                <div class="strategy-card">
                    <div class="strategy-header">
                        <span class="strategy-title" style="color: #f87171;">🌱 New Customers</span>
                    </div>
                    <div class="strategy-body">
                        <p><strong>Behavior:</strong> Short lifetime tenure, low frequency of orders, but actively engaged during their sign-up window.</p>
                        <div class="strategy-action">
                            <strong>Action Plan:</strong> Welcome series discount offers, onboarding tutorials, and prompt loyalty registration incentives.
                        </div>
                    </div>
                </div>
            </div>
        </section>
    </div>
</body>
</html>
"""
    html_path = os.path.join(output_dir, "customer_segmentation_report.html")
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_content)
        
    return md_path
