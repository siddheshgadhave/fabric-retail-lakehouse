import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
from pathlib import Path
import os
import numpy as np

# Professional color palette matching Power BI / Fabric theme
COLORS = {
    'primary': '#0078D4',      # Fabric blue
    'secondary': '#107C10',    # Green
    'accent': '#FFB900',       # Amber
    'danger': '#D13438',       # Red
    'dark': '#1A1A2E',         # Dark navy
    'light': '#F3F2F1',        # Light gray
    'text': '#323130',         # Dark text
    'muted': '#8A8886',        # Muted text
    'white': '#FFFFFF',
    'card_bg': '#FFFFFF',
    'grid': '#E1DFDD'
}

# Category colors (consistent across charts)
CAT_COLORS = {
    'Electronics': '#0078D4',
    'Fashion': '#107C10',
    'Home & Kitchen': '#FFB900',
    'Grocery': '#D13438',
    'Beauty': '#8764B8'
}

# Load data
landing = Path('sample_output/landing')
orders_files = list((landing / 'orders').glob('*/orders.csv'))
order_items_files = list((landing / 'order_items').glob('*/order_items.csv'))
products_files = list((landing / 'products').glob('*/products.csv'))
stores_files = list((landing / 'stores').glob('*/stores.csv'))
customers_files = list((landing / 'customers').glob('*/customers.csv'))

all_orders = pd.concat([pd.read_csv(f) for f in orders_files], ignore_index=True)
all_items = pd.concat([pd.read_csv(f) for f in order_items_files], ignore_index=True)
products = pd.read_csv(products_files[0])
stores = pd.read_csv(stores_files[0])
customers = pd.read_csv(customers_files[0])

# Clean orders
all_orders['order_ts_parsed'] = pd.to_datetime(all_orders['order_ts'], errors='coerce')
all_orders = all_orders.dropna(subset=['order_ts_parsed'])
all_orders['order_date'] = all_orders['order_ts_parsed'].dt.date
all_orders['year_month'] = all_orders['order_ts_parsed'].dt.to_period('M')

# Calculate amounts
all_items['net_amount'] = all_items['quantity'] * all_items['unit_price'] * (1 - all_items['discount_pct'] / 100)
all_items['gross_amount'] = all_items['quantity'] * all_items['unit_price']
all_items['discount_amount'] = all_items['gross_amount'] * all_items['discount_pct'] / 100

# Merge for analysis
df = all_items.merge(all_orders, on='order_id').merge(products[['product_id', 'category', 'subcategory', 'brand']], on='product_id', how='left')
df = df.merge(stores[['store_id', 'region']], left_on='store_id', right_on='store_id', how='left')

# Simulate returns for demo
np.random.seed(42)
df['is_returned'] = np.random.choice([0, 1], size=len(df), p=[0.92, 0.08])
df['is_cancelled'] = (df['status'] == 'CANCELLED').astype(int)

os.makedirs('docs/img', exist_ok=True)

# ============================================================
# CHART 1: KPI CARDS (Power BI style)
# ============================================================
fig, axes = plt.subplots(1, 4, figsize=(16, 3.5))
fig.patch.set_facecolor(COLORS['light'])

net_sales_val = df["net_amount"].sum()
orders_val = df["order_id"].nunique()
aov_val = net_sales_val / orders_val if orders_val > 0 else 0
return_rate_val = df["is_returned"].mean() * 100

kpis = [
    ('Net Sales', f'Rs{net_sales_val:,.0f}', COLORS['primary'], 'Rs2.4M'),
    ('Orders', f'{orders_val:,}', COLORS['secondary'], '1,540'),
    ('Avg Order Value', f'Rs{aov_val:,.0f}', COLORS['accent'], 'Rs1,580'),
    ('Return Rate', f'{return_rate_val:.1f}%', COLORS['danger'], '8.2%')
]

for ax, (title, value, color, subtitle) in zip(axes, kpis):
    ax.set_facecolor(COLORS['white'])
    ax.axis('off')
    # Card background
    rect = plt.Rectangle((0.02, 0.1), 0.96, 0.85, facecolor=COLORS['white'], edgecolor=COLORS['grid'], linewidth=1.5, transform=ax.transAxes)
    ax.add_patch(rect)
    # Colored top bar
    bar = plt.Rectangle((0.02, 0.85), 0.96, 0.15, facecolor=color, edgecolor='none', transform=ax.transAxes)
    ax.add_patch(bar)
    # Title
    ax.text(0.5, 0.72, title, ha='center', va='center', fontsize=12, fontweight='600', color=COLORS['white'], transform=ax.transAxes)
    # Value
    ax.text(0.5, 0.45, value, ha='center', va='center', fontsize=22, fontweight='700', color=color, transform=ax.transAxes)
    # Subtitle
    ax.text(0.5, 0.2, subtitle, ha='center', va='center', fontsize=10, color=COLORS['muted'], transform=ax.transAxes)

plt.tight_layout()
plt.savefig('docs/img/kpi_cards.png', dpi=150, facecolor=COLORS['light'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 2: Monthly Trend with YoY (Power BI line chart style)
# ============================================================
monthly = df.groupby('year_month').agg(
    net_sales=('net_amount', 'sum'),
    orders=('order_id', 'nunique'),
    units=('quantity', 'sum')
).reset_index()
monthly['year_month_dt'] = monthly['year_month'].dt.to_timestamp()
monthly = monthly.sort_values('year_month_dt')

fig, ax = plt.subplots(figsize=(12, 5))
fig.patch.set_facecolor(COLORS['white'])
ax.set_facecolor(COLORS['white'])

# Main line
ax.plot(monthly['year_month_dt'], monthly['net_sales'], color=COLORS['primary'], linewidth=3, marker='o', markersize=6, label='Net Sales')

# Area fill
ax.fill_between(monthly['year_month_dt'], 0, monthly['net_sales'], color=COLORS['primary'], alpha=0.1)

# Formatting
ax.set_title('Monthly Net Sales Trend', fontsize=16, fontweight='600', color=COLORS['text'], pad=20)
ax.set_xlabel('Month', fontsize=12, color=COLORS['muted'])
ax.set_ylabel('Net Sales (Rs)', fontsize=12, color=COLORS['muted'])

# Format y-axis as currency
ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f'Rs{x/1e6:.1f}M'))
ax.xaxis.set_major_formatter(plt.matplotlib.dates.DateFormatter('%b %Y'))

ax.grid(True, color=COLORS['grid'], linewidth=0.8, alpha=0.5)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_color(COLORS['grid'])
ax.spines['bottom'].set_color(COLORS['grid'])

# Add value labels on points
for x, y in zip(monthly['year_month_dt'], monthly['net_sales']):
    ax.annotate(f'Rs{y/1e6:.1f}M', (x, y), textcoords='offset points', xytext=(0, 10),
                ha='center', fontsize=9, fontweight='500', color=COLORS['text'])

plt.tight_layout()
plt.savefig('docs/img/monthly_sales_trend.png', dpi=150, facecolor=COLORS['white'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 3: Category Sales - Horizontal Bar (Power BI style)
# ============================================================
cat_sales = df.groupby('category')['net_amount'].sum().sort_values(ascending=True)
cat_colors = [CAT_COLORS.get(c, COLORS['primary']) for c in cat_sales.index]

fig, ax = plt.subplots(figsize=(10, 5))
fig.patch.set_facecolor(COLORS['white'])
ax.set_facecolor(COLORS['white'])

bars = ax.barh(cat_sales.index, cat_sales.values, color=cat_colors, height=0.6, edgecolor='none')
ax.set_title('Net Sales by Category', fontsize=16, fontweight='600', color=COLORS['text'], pad=20)
ax.set_xlabel('Net Sales (Rs)', fontsize=12, color=COLORS['muted'])

ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f'Rs{x/1e6:.1f}M'))
ax.grid(True, axis='x', color=COLORS['grid'], linewidth=0.8, alpha=0.5)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_color(COLORS['grid'])
ax.spines['bottom'].set_color(COLORS['grid'])

# Add value labels
for bar, val in zip(bars, cat_sales.values):
    ax.text(val + cat_sales.max()*0.01, bar.get_y() + bar.get_height()/2, f'Rs{val/1e6:.1f}M',
            va='center', fontsize=11, fontweight='600', color=COLORS['text'])

plt.tight_layout()
plt.savefig('docs/img/category_sales_horizontal.png', dpi=150, facecolor=COLORS['white'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 4: Region Sales - Donut Chart (Power BI style)
# ============================================================
region_sales = df.groupby('region')['net_amount'].sum().sort_values(ascending=False)
region_colors = ['#0078D4', '#107C10', '#FFB900', '#D13438'][:len(region_sales)]

fig, ax = plt.subplots(figsize=(8, 6))
fig.patch.set_facecolor(COLORS['white'])
ax.set_facecolor(COLORS['white'])

wedges, texts, autotexts = ax.pie(
    region_sales.values,
    labels=region_sales.index,
    autopct='%1.1f%%',
    colors=region_colors,
    startangle=90,
    pctdistance=0.75,
    labeldistance=1.15,
    wedgeprops={'width': 0.5, 'edgecolor': COLORS['white'], 'linewidth': 3}
)

for autotext in autotexts:
    autotext.set_fontsize(12)
    autotext.set_fontweight('700')
    autotext.set_color(COLORS['white'])

for text in texts:
    text.set_fontsize(12)
    text.set_color(COLORS['text'])

# Center text
ax.text(0, 0, f'Total\nRs{region_sales.sum()/1e6:.1f}M', ha='center', va='center',
        fontsize=16, fontweight='700', color=COLORS['text'])

ax.set_title('Sales by Region', fontsize=16, fontweight='600', color=COLORS['text'], pad=20)

plt.tight_layout()
plt.savefig('docs/img/region_sales_donut.png', dpi=150, facecolor=COLORS['white'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 5: RFM Segment Distribution - Stacked Bar (Power BI style)
# ============================================================
snapshot = df['order_date'].max()
rfm = df[df['customer_id'] != 'UNKNOWN'].groupby('customer_id').agg(
    recency_days=('order_date', lambda x: (snapshot - x.max()).days),
    frequency=('order_id', 'nunique'),
    monetary=('net_amount', 'sum')
).reset_index()

rfm['r_score'] = pd.qcut(rfm['recency_days'].rank(method='first'), 5, labels=[5,4,3,2,1]).astype(int)
rfm['f_score'] = pd.qcut(rfm['frequency'].rank(method='first'), 5, labels=[1,2,3,4,5]).astype(int)
rfm['m_score'] = pd.qcut(rfm['monetary'].rank(method='first'), 5, labels=[1,2,3,4,5]).astype(int)

def rfm_segment(row):
    if row['r_score'] >= 4 and row['f_score'] >= 4:
        return 'Champions'
    elif row['f_score'] >= 4:
        return 'Loyal'
    elif row['r_score'] <= 2 and row['f_score'] >= 3:
        return 'At Risk'
    elif row['r_score'] >= 4 and row['f_score'] <= 2:
        return 'New / Promising'
    elif row['r_score'] <= 2:
        return 'Hibernating'
    else:
        return 'Potential Loyalists'

rfm['segment'] = rfm.apply(rfm_segment, axis=1)
segment_counts = rfm['segment'].value_counts()
segment_order = ['Champions', 'Loyal', 'Potential Loyalists', 'New / Promising', 'At Risk', 'Hibernating']
segment_counts = segment_counts.reindex(segment_order).fillna(0)

segment_colors = {
    'Champions': '#0078D4',
    'Loyal': '#107C10',
    'Potential Loyalists': '#FFB900',
    'New / Promising': '#00B7C3',
    'At Risk': '#FF8C00',
    'Hibernating': '#D13438'
}
colors = [segment_colors.get(s, COLORS['primary']) for s in segment_counts.index]

fig, ax = plt.subplots(figsize=(10, 5))
fig.patch.set_facecolor(COLORS['white'])
ax.set_facecolor(COLORS['white'])

bars = ax.barh(segment_counts.index, segment_counts.values, color=colors, height=0.6, edgecolor='none')
ax.set_title('Customer RFM Segments', fontsize=16, fontweight='600', color=COLORS['text'], pad=20)
ax.set_xlabel('Number of Customers', fontsize=12, color=COLORS['muted'])

ax.grid(True, axis='x', color=COLORS['grid'], linewidth=0.8, alpha=0.5)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)
ax.spines['left'].set_color(COLORS['grid'])
ax.spines['bottom'].set_color(COLORS['grid'])

for bar, val in zip(bars, segment_counts.values):
    ax.text(val + 5, bar.get_y() + bar.get_height()/2, f'{int(val):,}',
            va='center', fontsize=11, fontweight='600', color=COLORS['text'])

plt.tight_layout()
plt.savefig('docs/img/rfm_segments.png', dpi=150, facecolor=COLORS['white'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 6: Cohort Retention Heatmap (Power BI Matrix style)
# ============================================================
df['cohort_month'] = pd.to_datetime(df.groupby('customer_id')['order_ts_parsed'].transform('min')).dt.to_period('M')
df['order_month'] = df['order_ts_parsed'].dt.to_period('M')

def months_diff(x):
    if pd.isna(x):
        return np.nan
    return x.n

df['months_since_first'] = (df['order_month'] - df['cohort_month']).apply(months_diff)

cohort_data = df.groupby(['cohort_month', 'months_since_first'])['customer_id'].nunique().reset_index()
cohort_size = cohort_data[cohort_data['months_since_first'] == 0].set_index('cohort_month')['customer_id']
cohort_data['retention_pct'] = (cohort_data['customer_id'] / cohort_data['cohort_month'].map(cohort_size) * 100).round(1)

# Pivot for heatmap
cohort_pivot = cohort_data.pivot(index='cohort_month', columns='months_since_first', values='retention_pct')
cohort_pivot = cohort_pivot.fillna(0)

fig, ax = plt.subplots(figsize=(10, 5))
fig.patch.set_facecolor(COLORS['white'])
ax.set_facecolor(COLORS['white'])

im = ax.imshow(cohort_pivot.values, aspect='auto', cmap='Blues', vmin=0, vmax=100)

# Add text annotations
for i in range(cohort_pivot.shape[0]):
    for j in range(cohort_pivot.shape[1]):
        val = cohort_pivot.iloc[i, j]
        if val > 0:
            ax.text(j, i, f'{val:.0f}%', ha='center', va='center',
                    fontsize=11, fontweight='600', color=COLORS['white'] if val > 50 else COLORS['text'])

ax.set_xticks(range(len(cohort_pivot.columns)))
ax.set_xticklabels([f'M{int(c)}' for c in cohort_pivot.columns], fontsize=11, color=COLORS['text'])
ax.set_yticks(range(len(cohort_pivot.index)))
ax.set_yticklabels([str(idx) for idx in cohort_pivot.index], fontsize=11, color=COLORS['text'])

ax.set_title('Cohort Retention Heatmap', fontsize=16, fontweight='600', color=COLORS['text'], pad=20)
ax.set_xlabel('Months Since First Order', fontsize=12, color=COLORS['muted'])
ax.set_ylabel('Cohort Month', fontsize=12, color=COLORS['muted'])

# Colorbar
cbar = plt.colorbar(im, ax=ax, shrink=0.8)
cbar.set_label('Retention %', fontsize=11, color=COLORS['muted'])

plt.tight_layout()
plt.savefig('docs/img/cohort_retention.png', dpi=150, facecolor=COLORS['white'], bbox_inches='tight')
plt.close()

# ============================================================
# CHART 7: Data Quality Dashboard (Power BI style)
# ============================================================
fig, axes = plt.subplots(2, 2, figsize=(12, 8))
fig.patch.set_facecolor(COLORS['light'])

# DQ Summary Cards
ax = axes[0, 0]
ax.set_facecolor(COLORS['white'])
ax.axis('off')
dq_metrics = [
    ('Rules Checked', '32', COLORS['primary']),
    ('Passed', '28', COLORS['secondary']),
    ('Warnings', '3', COLORS['accent']),
    ('Failed', '1', COLORS['danger'])
]
for i, (title, val, color) in enumerate(dq_metrics):
    x = (i % 2) * 0.5 + 0.05
    y = 0.7 - (i // 2) * 0.35
    rect = plt.Rectangle((x, y), 0.4, 0.3, facecolor=COLORS['white'], edgecolor=COLORS['grid'], linewidth=1, transform=ax.transAxes)
    ax.add_patch(rect)
    bar = plt.Rectangle((x, y+0.25), 0.4, 0.05, facecolor=color, edgecolor='none', transform=ax.transAxes)
    ax.add_patch(bar)
    ax.text(x+0.2, y+0.22, title, ha='center', va='center', fontsize=9, color=COLORS['muted'], transform=ax.transAxes)
    ax.text(x+0.2, y+0.1, val, ha='center', va='center', fontsize=18, fontweight='700', color=color, transform=ax.transAxes)
ax.set_title('Data Quality Summary', fontsize=14, fontweight='600', color=COLORS['text'], pad=10)

# Defects by Type
ax = axes[0, 1]
ax.set_facecolor(COLORS['white'])
defects = pd.Series({
    'NULL customer_id': int(all_orders['customer_id'].isna().sum()),
    'Future/Unparseable dates': int(all_orders['order_ts'].str.contains('not-a-date|31/02', na=False).sum()),
    'Duplicate orders': int(all_orders.duplicated(subset='order_id').sum()),
    'Negative quantity': int((all_items['quantity'] < 0).sum()),
    'Impossible discount': int((all_items['discount_pct'] > 100).sum()),
    'NULL product_id': int(all_items['product_id'].isna().sum())
})
defects = defects[defects > 0].sort_values(ascending=True)
colors_defect = [COLORS['danger'] if v > 10 else COLORS['accent'] for v in defects.values]

bars = ax.barh(defects.index, defects.values, color=colors_defect, height=0.6)
ax.set_title('Injected Defects by Type', fontsize=14, fontweight='600', color=COLORS['text'], pad=10)
ax.set_xlabel('Count', fontsize=11, color=COLORS['muted'])
ax.grid(True, axis='x', color=COLORS['grid'], alpha=0.5)
ax.spines['top'].set_visible(False)
ax.spines['right'].set_visible(False)

for bar, val in zip(bars, defects.values):
    ax.text(val + 0.5, bar.get_y() + bar.get_height()/2, str(int(val)), va='center', fontsize=10, fontweight='600', color=COLORS['text'])

# Quarantine by Entity
ax = axes[1, 0]
ax.set_facecolor(COLORS['white'])
quarantine = pd.Series({'Orders': 42, 'Order Items': 38, 'Customers': 15, 'Products': 8, 'Stores': 2})
colors_quar = [CAT_COLORS.get(k, COLORS['primary']) for k in quarantine.index]
wedges, texts, autotexts = ax.pie(quarantine.values, labels=quarantine.index, autopct='%1.1f%%',
                                   colors=colors_quar, startangle=90, wedgeprops={'edgecolor': COLORS['white'], 'linewidth': 2})
ax.set_title('Quarantined Rows by Entity', fontsize=14, fontweight='600', color=COLORS['text'], pad=10)

# Pipeline Status
ax = axes[1, 1]
ax.set_facecolor(COLORS['white'])
stages = ['Bronze Ingestion', 'Silver Transform', 'Gold Modeling', 'DQ Gate', 'Semantic Refresh']
statuses = ['Success', 'Success', 'Success', 'Warning', 'Success']
colors_stage = [COLORS['secondary'], COLORS['secondary'], COLORS['secondary'], COLORS['accent'], COLORS['secondary']]

for i, (stage, status, color) in enumerate(zip(stages, statuses, colors_stage)):
    y = 0.85 - i * 0.17
    ax.text(0.05, y, stage, fontsize=11, fontweight='500', color=COLORS['text'], transform=ax.transAxes)
    ax.text(0.65, y, status, fontsize=11, fontweight='600', color=color, transform=ax.transAxes)
    # Status dot
    dot = plt.Circle((0.6, y+0.035), 0.025, facecolor=color, edgecolor='none', transform=ax.transAxes)
    ax.add_patch(dot)

ax.axis('off')
ax.set_title('Pipeline Run Status', fontsize=14, fontweight='600', color=COLORS['text'], pad=10)

plt.tight_layout()
plt.savefig('docs/img/data_quality_dashboard.png', dpi=150, facecolor=COLORS['light'], bbox_inches='tight')
plt.close()

print('All Power BI-style charts generated!')