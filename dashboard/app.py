"""Global Partners analytics dashboards. Reads published Redshift data only."""
import os
import re
import time
from pathlib import Path
import boto3
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv

# Redshift Data API helpers (self-contained; no separate warehouse.py required).
NUMERIC_TYPES = {"int2","int4","int8","smallint","integer","bigint",
                 "float4","float8","float","real","double precision","numeric","decimal"}


def records_to_frame(records, metadata):
    columns = [m["name"] for m in metadata]
    rows = [[None if field.get("isNull") else next(iter(field.values()))
             for field in record] for record in records]
    df = pd.DataFrame(rows, columns=columns)
    for col in metadata:
        if col.get("typeName", "").lower() in NUMERIC_TYPES:
            df[col["name"]] = pd.to_numeric(df[col["name"]], errors="coerce")
    return df


def read_query(client, workgroup, database, secret, sql, parameters=(), timeout=120):
    # App supplies fixed SELECT templates and bound values, not user-authored SQL.
    if not re.match(r"^\s*(SELECT|WITH)\b", sql, re.I):
        raise ValueError("Dashboard supports read queries only.")
    request = dict(WorkgroupName=workgroup, Database=database,
                   SecretArn=secret, Sql=sql)
    if parameters:
        request["Parameters"] = [{"name": k, "value": str(v)} for k,v in parameters]
    sid = client.execute_statement(**request)["Id"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = client.describe_statement(Id=sid)
        status = result["Status"]
        if status == "FINISHED":
            break
        if status in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Warehouse statement {sid} did not complete.")
        time.sleep(0.75)
    else:
        # Cancel our own timed-out query if permitted; no write operations.
        try:
            client.cancel_statement(Id=sid)
        except Exception:
            pass
        raise TimeoutError("Warehouse query timed out.")
    records, metadata, token = [], [], None
    while True:
        req = {"Id":sid}
        if token:
            req["NextToken"] = token
        page = client.get_statement_result(**req)
        metadata = page.get("ColumnMetadata") or metadata
        records.extend(page["Records"])
        token = page.get("NextToken")
        if not token:
            return records_to_frame(records, metadata)


def sales_filter(start, end, location="All", app="All"):
    clauses = ["order_date BETWEEN CAST(:start_date AS DATE) AND CAST(:end_date AS DATE)"]
    params = [("start_date", str(start)), ("end_date", str(end))]
    if location != "All":
        clauses.append("restaurant_id = :location")
        params.append(("location",location))
    if app != "All":
        clauses.append("app_name = :app")
        params.append(("app",app))
    return " AND ".join(clauses), tuple(params)


app_dir = Path(__file__).resolve().parent
project_dir = app_dir.parent if app_dir.name == "dashboard" else app_dir
load_dotenv(project_dir / ".env")
st.set_page_config(page_title="Global Partners | Analytics", page_icon="📊",
                   layout="wide", initial_sidebar_state="expanded")

# Styling only: no user-provided HTML.
st.markdown("""
<style>
.block-container {max-width: 1480px; padding-top: 2rem; padding-bottom: 3rem}
[data-testid="stSidebar"] {background-color:#EDF2F5;border-right:1px solid #DCE5EA}
[data-testid="stMetric"] {background:#FFFFFF;border:1px solid #DFE7EC;
  border-radius:14px;padding:17px 18px;box-shadow:0 2px 8px #18364A08}
[data-testid="stMetricValue"] {font-size:1.9rem;font-weight:650;color:#183A48}
[data-testid="stMetricLabel"] {color:#526B78;font-weight:550}
h1 {letter-spacing:-.045em;color:#123744}
h2 {letter-spacing:-.025em}
[data-testid="stSidebar"] h2 {color:#133B49}
div[data-testid="stPlotlyChart"] {background:white; border-radius:14px;
  border:1px solid #DFE7EC;padding:8px}
</style>
""", unsafe_allow_html=True)

REGION = os.getenv("AWS_REGION", "us-east-1")
WORKGROUP = os.getenv("REDSHIFT_WORKGROUP", "global-partners-wg")
DATABASE = os.getenv("REDSHIFT_DATABASE", "dev")
SECRET = os.getenv("REDSHIFT_SECRET_ARN", "")
COLORS = ["#087F75", "#3F7CA4", "#E5A449", "#98A9B2", "#A66A89"]
TIER = {"High":"#087F75","Medium":"#3F7CA4","Low":"#E5A449"}
STATUS = {"Member":"#087F75","Non-member":"#3F7CA4","Unknown":"#98A9B2"}

@st.cache_resource
def client(region):
    return boto3.client("redshift-data",region_name=region)

@st.cache_data(ttl=30, show_spinner=False)
def publication(region, wg, db, secret):
    return read_query(client(region), wg, db, secret,
                      """SELECT batch_id,run_id,as_of_date,published_at
                         FROM pipeline_control.publications
                         ORDER BY published_at DESC LIMIT 1""")

@st.cache_data(ttl=300, show_spinner="Querying published warehouse…")
def query(region, wg, db, secret, version, sql, params=()):
    # version is the successful Gold run ID: a new publication invalidates prior results.
    return read_query(client(region), wg, db, secret, sql, params)

def fetch(sql, params=()):
    return query(REGION, WORKGROUP, DATABASE, SECRET, VERSION, sql, tuple(params))

def money(value):
    return "—" if pd.isna(value) else f"${float(value):,.2f}"

def number(value):
    return "—" if pd.isna(value) else f"{int(value):,}"

def pct(value):
    return "—" if pd.isna(value) else f"{100*float(value):.1f}%"

def decimal(value):
    return "—" if pd.isna(value) else f"{float(value):,.1f}"

def heading(title, detail):
    st.title(title)
    st.caption(detail)

def metric_row(values):
    for col,(label,value) in zip(st.columns(len(values)),values):
        col.metric(label, value)

def chart(fig, height=340, money_axis=None):
    fig.update_layout(
        template="plotly_white", height=height, font=dict(family="Arial",color="#284955",size=12),
        paper_bgcolor="#FFFFFF",plot_bgcolor="#FFFFFF",
        margin=dict(l=32,r=24,t=48,b=30),
        title_font=dict(size=16,color="#183A48"),
        legend=dict(orientation="h",y=-0.18,title_text=""),
        hoverlabel=dict(bgcolor="white",font_color="#183A48"),
    )
    fig.update_xaxes(showgrid=False,title_text=None)
    fig.update_yaxes(gridcolor="#E7EDF0",title_text=None)
    if money_axis == "y":
        fig.update_yaxes(tickprefix="$",tickformat=",.0f")
    elif money_axis == "x":
        fig.update_xaxes(tickprefix="$",tickformat=",.0f")
    st.plotly_chart(fig, width="stretch",config={"displaylogo":False})

def bar(df,x,y,title, horizontal=False,color=None,color_map=None, currency=False,height=340):
    if df.empty:
        st.info("No records for this selection.")
        return
    fig=px.bar(df,x=x,y=y,title=title,orientation="h" if horizontal else "v",
               color=color,color_discrete_map=color_map,color_discrete_sequence=COLORS)
    if horizontal:
        fig.update_yaxes(autorange="reversed")
    chart(fig,height,"x" if currency and horizontal else "y" if currency else None)

def line(df,x,y,title,currency=False):
    if df.empty:
        st.info("No records for this selection.")
        return
    fig=px.line(df,x=x,y=y,title=title,color_discrete_sequence=COLORS)
    fig.update_traces(line=dict(width=2.8))
    chart(fig,360,"y" if currency else None)

def status_labels(series):
    return series.map(lambda v: "Unknown" if pd.isna(v) else
                      "Member" if str(v).strip().lower() in ("true","t","1") else "Non-member")

def table(df):
    st.dataframe(df,hide_index=True,width="stretch")

def overview():
    heading("Business overview","Sales performance across Alltown Fresh locations and platforms")
    bounds=fetch("SELECT MIN(order_date) AS first_date,MAX(order_date) AS last_date FROM core.fact_orders").iloc[0]
    lo,hi=pd.Timestamp(bounds.first_date).date(),pd.Timestamp(bounds.last_date).date()
    stores=fetch("SELECT restaurant_id FROM core.dim_restaurant ORDER BY restaurant_id")["restaurant_id"].tolist()
    apps=fetch("SELECT DISTINCT app_name FROM core.fact_orders WHERE app_name IS NOT NULL ORDER BY app_name")["app_name"].tolist()
    with st.container(border=True):
        a,b,c,d=st.columns([2,2,2,1])
        dates=a.date_input("Order date range",(lo,hi),min_value=lo,max_value=hi)
        location=b.selectbox("Restaurant",["All"]+stores,
                             format_func=lambda v:v if v=="All" else f"Location …{v[-8:]}")
        app=c.selectbox("Ordering platform",["All"]+apps)
        period=d.selectbox("Trend grain",["Monthly","Weekly","Daily"])
    if not isinstance(dates,(list,tuple)) or len(dates)!=2:
        st.info("Select both dates.")
        return
    where,params=sales_filter(dates[0],dates[1],location,app)
    total=fetch(f"""SELECT COALESCE(SUM(order_revenue),0) AS revenue,
                    COUNT(*) AS orders,COUNT(DISTINCT user_id) AS customers,
                    AVG(order_revenue) AS aov,
                    SUM(CASE WHEN user_id IS NULL THEN 1 ELSE 0 END) AS guests
                    FROM core.fact_orders WHERE {where}""",params).iloc[0]
    metric_row([("Recorded revenue",money(total.revenue)),("Orders",number(total.orders)),
                ("Identified customers",number(total.customers)),("Average order value",money(total.aov))])
    unit={"Monthly":"month","Weekly":"week","Daily":"day"}[period]
    trend=fetch(f"""SELECT CAST(DATE_TRUNC('{unit}',order_date) AS DATE) AS period,
                SUM(order_revenue) AS revenue,COUNT(*) AS orders
                FROM core.fact_orders WHERE {where} GROUP BY 1 ORDER BY 1""",params)
    category=fetch(f"""SELECT COALESCE(item_category,'Unknown') AS category,
                 SUM(line_revenue) AS revenue,SUM(item_quantity) AS quantity
                 FROM core.fact_order_items WHERE {where}
                 GROUP BY 1 ORDER BY revenue DESC LIMIT 12""",params)
    a,b=st.columns([1.7,1])
    with a:
        line(trend,"period","revenue",f"{period} revenue",True)
    with b:
        bar(category,"revenue","category","Top categories by revenue",True,currency=True,height=360)
    a,b=st.columns([1.7,1])
    with a:
        bar(trend,"period","orders",f"{period} order volume")
    with b:
        st.subheader("Customer mix")
        n=float(total.orders or 0)
        guests=0 if pd.isna(total.guests) else float(total.guests)
        mix=pd.DataFrame({"cohort":["Identified orders","Guest orders"],"orders":[n-guests,guests]})
        chart(px.pie(mix,names="cohort",values="orders",hole=.58,
                     color_discrete_sequence=COLORS,title="Orders by identification"),340)
    st.subheader("Sales by menu category")
    categories = fetch("SELECT DISTINCT item_category FROM core.fact_order_items WHERE item_category IS NOT NULL ORDER BY 1")["item_category"].tolist()
    selected_category = st.selectbox("Category trend", ["All categories"] + categories)
    category_where, category_params = where, params
    if selected_category != "All categories":
        category_where += " AND item_category = :category"
        category_params += (("category", selected_category),)
    category_trend = fetch(f"""SELECT CAST(DATE_TRUNC('{unit}',order_date) AS DATE) AS period,
                              SUM(line_revenue) AS revenue, SUM(item_quantity) AS quantity
                              FROM core.fact_order_items WHERE {category_where}
                              GROUP BY 1 ORDER BY 1""", category_params)
    line(category_trend, "period", "revenue", f"{period} category revenue — {selected_category}", True)
    st.caption("Revenue assumes recorded item_price is the extended line total (observed quantity/price patterns); recorded option charges are separate. Written unit-price definition needs business confirmation.")
    with st.expander("Sales detail"):
        table(trend)
        st.download_button("Download aggregated sales CSV",trend.to_csv(index=False),"sales_summary.csv","text/csv")

def customers():
    heading("Customer lifetime value & RFM","All-history observed customer revenue • RFM at the published analysis date")
    summary=fetch("""SELECT COUNT(*) AS customers,SUM(clv) AS total_clv,
                     AVG(clv) AS avg_clv,AVG(lifetime_orders) AS avg_orders
                     FROM analytics.customer_clv_current""").iloc[0]
    metric_row([("Customers",number(summary.customers)),("Lifetime revenue",money(summary.total_clv)),
                ("Average CLV",money(summary.avg_clv)),("Orders / customer",decimal(summary.avg_orders))])
    tiers=fetch("""SELECT clv_tier,COUNT(*) AS customers,SUM(clv) AS revenue,AVG(clv) AS avg_clv
                   FROM analytics.customer_clv_current GROUP BY 1""")
    tiers["clv_tier"]=pd.Categorical(tiers.clv_tier,["High","Medium","Low"],ordered=True)
    tiers=tiers.sort_values("clv_tier")
    segments=fetch("""SELECT segment,latest_loyalty,COUNT(*) AS customers
                      FROM analytics.customer_rfm GROUP BY 1,2""")
    segments["loyalty"]=status_labels(segments.latest_loyalty)
    a,b=st.columns(2)
    with a:
        chart(px.pie(tiers,names="clv_tier",values="customers",hole=.6,
                     title="CLV tier mix",color="clv_tier",color_discrete_map=TIER))
    with b:
        bar(tiers,"clv_tier","revenue","Lifetime revenue by tier",color="clv_tier",color_map=TIER,currency=True)
    a,b=st.columns(2)
    with a:
        bar(segments,"segment","customers","RFM segments by latest loyalty",
            color="loyalty",color_map=STATUS)
    with b:
        scores=fetch("""SELECT r_score,f_score,COUNT(*) AS customers
                        FROM analytics.customer_rfm GROUP BY 1,2""")
        matrix=scores.pivot(index="f_score",columns="r_score",values="customers").reindex(index=range(1,6),columns=range(1,6)).fillna(0)
        fig=go.Figure(go.Heatmap(z=matrix.values,x=list(range(1,6)),y=list(range(1,6)),
                     colorscale=[[0,"#E5F3F1"],[1,"#087F75"]],text=matrix.values.astype(int),texttemplate="%{text}"))
        fig.update_layout(title="Recency (x) × frequency (y) scores")
        chart(fig)
    grain=st.radio("CLV history resolution",["Monthly","Daily"],horizontal=True)
    condition="WHERE snapshot_date = LAST_DAY(snapshot_date) OR snapshot_date = CAST(:anchor AS DATE)" if grain=="Monthly" else ""
    params=(("anchor",ASOF),) if grain=="Monthly" else ()
    history=fetch(f"""SELECT snapshot_date,SUM(cumulative_clv) AS cumulative_clv
                      FROM analytics.customer_clv_daily {condition}
                      GROUP BY 1 ORDER BY 1""",params)
    line(history,"snapshot_date","cumulative_clv","Cumulative identified customer revenue",True)
    st.caption("CLV is observed historical revenue, not a forecast. Tier shares are rank-based; RFM uses a rolling 90-day window.")
    with st.expander("Individual customer history (authorized users only)"):
        cust=st.text_input("Enter a known customer ID",max_chars=100)
        if st.button("View customer history"):
            if not cust.strip():
                st.warning("Enter a customer ID.")
            else:
                hist=fetch("""SELECT snapshot_date,cumulative_clv,cumulative_orders
                              FROM analytics.customer_clv_daily
                              WHERE user_id = :customer ORDER BY snapshot_date""",(("customer",cust.strip()),))
                line(hist,"snapshot_date","cumulative_clv","Customer cumulative CLV",True)
                if not hist.empty:
                    table(hist.tail(15))

def churn_page():
    heading("Churn indicators","Threshold-based historical inactivity, not a churn prediction")
    stats=fetch("""SELECT COUNT(*) AS customers,
                   SUM(CASE WHEN at_risk THEN 1 ELSE 0 END) AS at_risk,
                   AVG(recency) AS avg_recency,AVG(avg_gap_days) AS avg_gap
                   FROM analytics.customer_churn""").iloc[0]
    rate=float(stats.at_risk)/float(stats.customers) if stats.customers else None
    metric_row([("At-risk customers",number(stats.at_risk)),("At-risk share",pct(rate)),
                ("Avg recency (days)",decimal(stats.avg_recency)),("Avg order gap (days)",decimal(stats.avg_gap))])
    buckets=fetch("""SELECT CASE WHEN recency<=30 THEN '0–30'
                    WHEN recency<=45 THEN '31–45' WHEN recency<=90 THEN '46–90'
                    WHEN recency<=180 THEN '91–180' ELSE '181+' END AS bucket,
                    COUNT(*) AS customers FROM analytics.customer_churn GROUP BY 1""")
    buckets["bucket"]=pd.Categorical(buckets.bucket,["0–30","31–45","46–90","91–180","181+"],ordered=True)
    cohorts=fetch("""SELECT CASE WHEN at_risk THEN 'At risk' ELSE 'Active by rule' END AS cohort,
                    COUNT(*) AS customers,AVG(recency) AS avg_recency,
                    AVG(avg_gap_days) AS avg_gap_days,
                    AVG(spend_change_pct) AS avg_spend_change_pct,
                    COUNT(spend_change_pct) AS spend_change_observations
                    FROM analytics.customer_churn GROUP BY 1""")
    a,b=st.columns(2)
    with a: bar(buckets.sort_values("bucket"),"bucket","customers","Days since last order")
    with b: chart(px.pie(cohorts,names="cohort",values="customers",hole=.6,title="Inactivity flag",
                         color="cohort",color_discrete_map={"At risk":"#E5A449","Active by rule":"#087F75"}))
    st.subheader("Behavior comparison")
    a,b=st.columns(2)
    with a: bar(cohorts,"cohort","avg_gap_days","Average days between orders",color="cohort")
    with b: bar(cohorts,"cohort","avg_spend_change_pct","Average spend change (%) — prior spend > 0",color="cohort")
    table(cohorts)
    st.caption("At risk means >45 days since last order. Spend change compares two consecutive 90-day windows; undefined when prior spend was zero.")
    with st.expander("At-risk customers — authorized users only"):
        if st.button("Load 100 most inactive customers"):
            table(fetch("""SELECT user_id,recency,avg_gap_days,monetary,previous_spend,spend_change_pct
                           FROM analytics.customer_churn WHERE at_risk
                           ORDER BY recency DESC,user_id LIMIT 100"""))

def loyalty_page():
    heading("Loyalty performance","Compare observed membership cohorts, not causal program impact")
    cohorts=fetch("SELECT * FROM analytics.loyalty_performance")
    tx=fetch("SELECT * FROM analytics.loyalty_orders")
    engagement=fetch("SELECT * FROM analytics.loyalty_transaction_customer")
    for df,col in [(cohorts,"latest_loyalty"),(tx,"is_loyalty"),(engagement,"is_loyalty")]:
        df["membership"]=status_labels(df[col])
    m=cohorts.loc[cohorts.membership.eq("Member"),"customers"].sum()
    total=cohorts.customers.sum()
    metric_row([("Identified customers",number(total)),("Latest members",number(m)),
                ("Member share",pct(m/total if total else None))])
    a,b=st.columns(2)
    with a: bar(cohorts,"membership","avg_clv","Mean lifetime revenue by latest status",color="membership",color_map=STATUS,currency=True)
    with b: bar(tx,"membership","avg_order_value","Mean order value by transaction status",color="membership",color_map=STATUS,currency=True)
    cohorts["repeat_purchase_percent"]=cohorts.repeat_purchase_rate*100
    a,b=st.columns(2)
    with a: bar(cohorts,"membership","repeat_purchase_percent","Repeat purchase rate (%) — latest cohort",color="membership",color_map=STATUS)
    with b: bar(engagement,"membership","avg_repeat_orders","Mean repeat orders by transaction status",color="membership",color_map=STATUS)
    a,b=st.columns(2)
    with a: bar(engagement,"membership","avg_spend_per_customer","Average spend per customer — transaction status",color="membership",color_map=STATUS,currency=True)
    with b: bar(engagement,"membership","avg_orders_per_customer","Average orders per customer — transaction status",color="membership",color_map=STATUS)
    st.subheader("Latest status cohorts")
    table(cohorts.drop(columns=["latest_loyalty"]))
    with st.expander("Transaction-status metrics"):
        table(tx.drop(columns=["is_loyalty"]))
        table(engagement.drop(columns=["is_loyalty"]))
    st.caption("Latest-status cohorts are mutually exclusive; transaction-status customer cohorts can overlap. Unknown status is retained.")

def locations():
    heading("Location performance","All-history restaurant rankings and operational activity")
    df=fetch("SELECT * FROM analytics.location_performance ORDER BY revenue_rank,restaurant_id")
    if df.empty:
        st.info("No locations published.")
        return
    df["location"]=df["restaurant_id"].map(lambda v:f"…{v[-8:]}")
    metric_row([("Locations",number(len(df))),("Total revenue",money(df.revenue.sum())),
                ("Highest location revenue",money(df.revenue.max())),
                ("Avg order value (weighted)",money(df.revenue.sum()/df.orders.sum() if df.orders.sum() else None))])
    limit=st.slider("Locations displayed in ranking",min_value=1,max_value=max(2,len(df)),value=min(10,len(df)))
    top=df.head(limit)
    a,b=st.columns(2)
    with a: bar(top,"revenue","location","Top restaurants by revenue",True,currency=True,height=max(330,26*len(top)+90))
    with b: bar(df.tail(limit).sort_values("revenue"),"revenue","location","Lowest restaurants by revenue",True,currency=True,height=max(330,26*len(top)+90))
    fig=px.scatter(df,x="orders_per_day",y="avg_order_value",size="revenue",color="revenue_rank",
                   hover_name="location",title="Activity vs average order value",color_continuous_scale="Teal")
    chart(fig,380,"y")
    a,b=st.columns(2)
    with a: bar(top,"avg_order_quantity","location","Mean items per order — top revenue locations",True)
    with b:
        retention=top.assign(repeat_customer_pct=top.repeat_customer_rate*100)
        bar(retention,"repeat_customer_pct","location","Repeat customer rate (%) — top locations",True)
    table(df.drop(columns=["location"]))
    st.caption("Orders per day uses the inclusive observed operating date span, not only active transaction days. Restaurant identifiers are used because names are unavailable.")

def pricing():
    heading("Pricing, options & seasonality","Recorded charges and known holiday observations — no inferred promotion uplift")
    discount=fetch("SELECT * FROM analytics.discount_summary ORDER BY has_discount")
    count=discount.loc[discount.has_discount.eq(1),"orders"].sum()
    metric_row([("Orders with discount evidence",number(count)),
                ("Orders with paid options",number(discount.orders_with_paid_options.sum())),
                ("Recorded option charges",money(discount.recorded_option_charges.sum()))])
    if count==0:
        st.info("No orders with negative option-price discount evidence. Discount effectiveness, before/after comparisons and gross profit cannot be measured from the supplied fields.")
    discount["cohort"]=discount.has_discount.map({0:"No recorded discount evidence",1:"Negative option-price evidence"})
    a,b=st.columns(2)
    with a: bar(discount,"cohort","orders","Order volume by discount evidence")
    with b: bar(discount,"cohort","revenue","Recorded revenue by discount evidence",currency=True)
    st.caption("Zero rows with discount evidence means no observed qualifying records, not proof that discounts never occurred.")
    groups=fetch("SELECT DISTINCT item_category FROM analytics.pricing_analysis WHERE item_category IS NOT NULL ORDER BY 1").item_category.tolist()
    category=st.selectbox("Product category",["All"]+groups)
    where="WHERE item_category = :category" if category!="All" else ""
    params=(("category",category),) if where else ()
    items=fetch(f"""SELECT COALESCE(item_category,'Unknown') AS item_category,
                    COALESCE(item_name,'Unknown') AS item_name,revenue,quantity,
                    effective_avg_unit_price,recorded_option_charges,paid_option_lines
                    FROM analytics.pricing_analysis {where} ORDER BY revenue DESC LIMIT 15""",params)
    a,b=st.columns(2)
    with a: bar(items,"revenue","item_name","Top products by revenue",True,currency=True,height=460)
    with b: bar(items,"effective_avg_unit_price","item_name","Effective avg unit price",True,currency=True,height=460)
    st.subheader("Known holiday coverage")
    holiday=fetch("SELECT * FROM analytics.holiday_performance")
    holiday["day_type"]=holiday.is_holiday.map(lambda v:"Holiday" if str(v).lower() in ("true","t","1") else "Non-holiday")
    bar(holiday,"day_type","avg_daily_revenue","Average daily revenue for known 2023 flags",currency=True)
    table(holiday)
    st.caption("Only dates with supplied holiday flags are included; dates outside 2023 are unknown, not ordinary days.")
    with st.expander("Pricing and discount details"): table(items); table(discount)

def data_quality():
    heading("Data quality & lineage","Published batch, validation counts and metric definitions")
    with st.expander("Publication run ID"):
        st.code(VERSION,language=None)
    dq=fetch("SELECT check_name,record_count FROM analytics.data_quality_summary ORDER BY check_name")
    counts=dict(zip(dq.check_name,dq.record_count))
    def lookup(name): return number(counts[name]) if name in counts else "—"
    metric_row([("Source order lines",lookup("source_order_item_rows")),
                ("Valid order lines",lookup("valid_order_item_rows")),
                ("Valid options",lookup("valid_option_rows")),
                ("Valid orders",lookup("valid_orders"))])
    table(dq)
    st.download_button("Download data quality CSV",dq.to_csv(index=False),"data_quality.csv","text/csv")
    st.subheader("Metric contract and limitations")
    table(fetch("SELECT * FROM analytics.metric_definitions ORDER BY metric"))
    st.caption("Quality counts reflect the published batch. Snapshot extraction is full; target persistence is incremental.")

PAGES={"Business overview":overview,"CLV & RFM":customers,"Churn indicators":churn_page,
       "Loyalty performance":loyalty_page,"Location performance":locations,
       "Pricing & seasonality":pricing,"Data quality & lineage":data_quality}

with st.sidebar:
    st.markdown("## Global Partners")
    st.caption("RESTAURANT ANALYTICS")
    page=st.radio("Analysis",list(PAGES),label_visibility="collapsed")
    st.divider()
    if st.button("Refresh published data",width="stretch"):
        publication.clear(); query.clear(); st.rerun()
    st.caption(f"Redshift: {WORKGROUP} • {DATABASE}")
    st.caption("Read-only access · Historical batch analytics")

if not SECRET:
    heading("Connect to Global Partners","Configure access to the published Redshift warehouse.")
    st.info("Set REDSHIFT_SECRET_ARN in your local .env file. Use a read-only Redshift database user's secret.")
    st.stop()

try:
    pub=publication(REGION,WORKGROUP,DATABASE,SECRET)
    if pub.empty:
        st.info("No Gold publication recorded yet. Validate the Gold job and pipeline_control.publications.")
        st.stop()
    VERSION=str(pub.iloc[0]["run_id"])
    ASOF=str(pub.iloc[0]["as_of_date"])[:10]
    with st.sidebar:
        st.success("Published batch available")
        st.caption(f"Data as of {ASOF}")
        st.caption(f"Published {pub.iloc[0]['published_at']}")
    PAGES[page]()
except Exception as exc:
    # Do not print AWS errors, credentials or SQL in the browser.
    st.error("Unable to load published warehouse data. Verify AWS credentials, read-only grants and Redshift publication status.")
    st.caption(f"Error type: {type(exc).__name__}. Check local configuration or ask your AWS administrator.")
    if hasattr(exc, "response"):
        error = exc.response.get("Error", {})
        print(f"Redshift Data API diagnostic: {error.get('Code', type(exc).__name__)}; operation: {getattr(exc, 'operation_name', 'unknown')}; request ID: {exc.response.get('ResponseMetadata', {}).get('RequestId', 'unknown')}", flush=True)
