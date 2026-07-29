-- =====================================================================
-- CUSTOMER SEGMENTATION BUNDLE
-- INTERMEDIATE TABLES SCHEMA (SILVER & GOLD LAYERS)
-- =====================================================================
-- Description: Schema definitions for cleansed Silver tables and
--              engineered Gold feature tables used during processing.
-- =====================================================================

USE CATALOG cs_dev;

-- =====================================================================
-- SILVER LAYER - Cleansed and Validated Entities
-- =====================================================================
USE SCHEMA silver;

-- Silver customers - cleansed and validated
CREATE TABLE IF NOT EXISTS customers (
    customer_id             STRING        COMMENT 'Unique customer identifier',
    first_name              STRING        COMMENT 'Cleansed first name',
    last_name               STRING        COMMENT 'Cleansed last name',
    email                   STRING        COMMENT 'Validated and normalized email',
    phone                   STRING        COMMENT 'Standardized phone number',
    date_of_birth           DATE          COMMENT 'Date of birth',
    gender                  STRING        COMMENT 'Normalized gender (M, F, Other)',
    signup_date             DATE          COMMENT 'Customer registration date',
    customer_status         STRING        COMMENT 'Customer status (Active, Inactive, Churned)',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (customer_id)
) COMMENT 'Cleansed and validated customer profiles';

-- Silver customer addresses - validated
CREATE TABLE IF NOT EXISTS customer_addresses (
    address_id              STRING        COMMENT 'Unique address identifier',
    customer_id             STRING        COMMENT 'Foreign key to silver.customers',
    address_type            STRING        COMMENT 'Normalized address type',
    street_address          STRING        COMMENT 'Street address',
    city                    STRING        COMMENT 'City name',
    state_province          STRING        COMMENT 'State or province',
    postal_code             STRING        COMMENT 'Validated postal code',
    country                 STRING        COMMENT 'Country name',
    is_default              BOOLEAN       COMMENT 'Default address flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (address_id)
) COMMENT 'Validated customer addresses';

-- Silver loyalty accounts - validated
CREATE TABLE IF NOT EXISTS loyalty_accounts (
    loyalty_account_id      STRING        COMMENT 'Unique loyalty account identifier',
    customer_id             STRING        COMMENT 'Foreign key to silver.customers',
    loyalty_program         STRING        COMMENT 'Loyalty program name',
    membership_tier         STRING        COMMENT 'Membership tier',
    points_balance          INT           COMMENT 'Current points balance',
    points_lifetime         INT           COMMENT 'Lifetime points earned',
    member_since            DATE          COMMENT 'Membership start date',
    tier_upgrade_date       DATE          COMMENT 'Last tier upgrade date',
    expiration_date         DATE          COMMENT 'Membership expiration date',
    status                  STRING        COMMENT 'Account status',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (loyalty_account_id)
) COMMENT 'Validated loyalty program accounts';

-- Silver customer preferences
CREATE TABLE IF NOT EXISTS customer_preferences (
    preference_id           STRING        COMMENT 'Unique preference identifier',
    customer_id             STRING        COMMENT 'Foreign key to silver.customers',
    preferred_channel       STRING        COMMENT 'Preferred communication channel',
    preferred_language      STRING        COMMENT 'Preferred language',
    marketing_opt_in        BOOLEAN       COMMENT 'Marketing opt-in flag',
    newsletter_subscribed   BOOLEAN       COMMENT 'Newsletter subscription flag',
    sms_opt_in              BOOLEAN       COMMENT 'SMS opt-in flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (preference_id)
) COMMENT 'Validated customer preferences';

-- Silver categories
CREATE TABLE IF NOT EXISTS categories (
    category_id             STRING        COMMENT 'Unique category identifier',
    category_name           STRING        COMMENT 'Category name',
    parent_category_id      STRING        COMMENT 'Parent category ID',
    category_level          INT           COMMENT 'Hierarchy level',
    description             STRING        COMMENT 'Category description',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (category_id)
) COMMENT 'Validated product categories';

-- Silver brands
CREATE TABLE IF NOT EXISTS brands (
    brand_id                STRING        COMMENT 'Unique brand identifier',
    brand_name              STRING        COMMENT 'Brand name',
    brand_description       STRING        COMMENT 'Brand description',
    country_of_origin       STRING        COMMENT 'Country of origin',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (brand_id)
) COMMENT 'Validated product brands';

-- Silver products
CREATE TABLE IF NOT EXISTS products (
    product_id              STRING        COMMENT 'Unique product identifier',
    product_name            STRING        COMMENT 'Product name',
    product_description     STRING        COMMENT 'Product description',
    category_id             STRING        COMMENT 'Foreign key to silver.categories',
    brand_id                STRING        COMMENT 'Foreign key to silver.brands',
    sku                     STRING        COMMENT 'Stock keeping unit',
    price                   DECIMAL(10,2) COMMENT 'Product price',
    cost                    DECIMAL(10,2) COMMENT 'Product cost',
    is_active               BOOLEAN       COMMENT 'Active flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (product_id)
) COMMENT 'Validated product catalog';

-- Silver stores
CREATE TABLE IF NOT EXISTS stores (
    store_id                STRING        COMMENT 'Unique store identifier',
    store_name              STRING        COMMENT 'Store name',
    store_type              STRING        COMMENT 'Store type (Physical, Online, Outlet)',
    address                 STRING        COMMENT 'Store address',
    city                    STRING        COMMENT 'Store city',
    state_province          STRING        COMMENT 'Store state/province',
    country                 STRING        COMMENT 'Store country',
    postal_code             STRING        COMMENT 'Store postal code',
    manager                 STRING        COMMENT 'Store manager',
    phone                   STRING        COMMENT 'Store phone',
    email                   STRING        COMMENT 'Store email',
    opening_date            DATE          COMMENT 'Store opening date',
    is_active               BOOLEAN       COMMENT 'Active flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (store_id)
) COMMENT 'Validated store locations';

-- Silver orders
CREATE TABLE IF NOT EXISTS orders (
    order_id                STRING        COMMENT 'Unique order identifier',
    customer_id             STRING        COMMENT 'Foreign key to silver.customers',
    store_id                STRING        COMMENT 'Foreign key to silver.stores',
    order_date              DATE          COMMENT 'Order date',
    order_time              TIMESTAMP     COMMENT 'Order timestamp',
    order_status            STRING        COMMENT 'Order status',
    subtotal                DECIMAL(10,2) COMMENT 'Order subtotal',
    tax_amount              DECIMAL(10,2) COMMENT 'Tax amount',
    discount_amount         DECIMAL(10,2) COMMENT 'Discount amount',
    total_amount            DECIMAL(10,2) COMMENT 'Final total',
    promo_code              STRING        COMMENT 'Promo code used',
    order_channel           STRING        COMMENT 'Order channel',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (order_id)
) COMMENT 'Validated customer orders';

-- Silver order items
CREATE TABLE IF NOT EXISTS order_items (
    order_item_id           STRING        COMMENT 'Unique order item identifier',
    order_id                STRING        COMMENT 'Foreign key to silver.orders',
    product_id              STRING        COMMENT 'Foreign key to silver.products',
    quantity                INT           COMMENT 'Quantity ordered',
    unit_price              DECIMAL(10,2) COMMENT 'Unit price',
    discount_amount         DECIMAL(10,2) COMMENT 'Line item discount',
    line_total              DECIMAL(10,2) COMMENT 'Line total',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (order_item_id)
) COMMENT 'Validated order line items';

-- Silver payments
CREATE TABLE IF NOT EXISTS payments (
    payment_id              STRING        COMMENT 'Unique payment identifier',
    order_id                STRING        COMMENT 'Foreign key to silver.orders',
    payment_method_id       STRING        COMMENT 'Foreign key to payment_methods',
    payment_date            DATE          COMMENT 'Payment date',
    payment_time            TIMESTAMP     COMMENT 'Payment timestamp',
    payment_amount          DECIMAL(10,2) COMMENT 'Payment amount',
    payment_status          STRING        COMMENT 'Payment status',
    transaction_id          STRING        COMMENT 'Transaction ID',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (payment_id)
) COMMENT 'Validated payment transactions';

-- Silver payment methods
CREATE TABLE IF NOT EXISTS payment_methods (
    payment_method_id       STRING        COMMENT 'Unique payment method identifier',
    payment_method_name     STRING        COMMENT 'Payment method name',
    payment_type            STRING        COMMENT 'Payment type',
    is_active               BOOLEAN       COMMENT 'Active flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (payment_method_id)
) COMMENT 'Validated payment methods';

-- Silver campaigns
CREATE TABLE IF NOT EXISTS campaigns (
    campaign_id             STRING        COMMENT 'Unique campaign identifier',
    campaign_name           STRING        COMMENT 'Campaign name',
    campaign_type           STRING        COMMENT 'Campaign type',
    start_date              DATE          COMMENT 'Campaign start date',
    end_date                DATE          COMMENT 'Campaign end date',
    target_segment          STRING        COMMENT 'Target segment',
    budget                  DECIMAL(10,2) COMMENT 'Campaign budget',
    status                  STRING        COMMENT 'Campaign status',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (campaign_id)
) COMMENT 'Validated marketing campaigns';

-- Silver promotions
CREATE TABLE IF NOT EXISTS promotions (
    promotion_id            STRING        COMMENT 'Unique promotion identifier',
    promotion_name          STRING        COMMENT 'Promotion name',
    promotion_type          STRING        COMMENT 'Promotion type',
    discount_value          DECIMAL(10,2) COMMENT 'Discount value',
    min_purchase_amount     DECIMAL(10,2) COMMENT 'Minimum purchase amount',
    start_date              DATE          COMMENT 'Promotion start date',
    end_date                DATE          COMMENT 'Promotion end date',
    promo_code              STRING        COMMENT 'Promotional code',
    max_uses                INT           COMMENT 'Maximum uses',
    is_active               BOOLEAN       COMMENT 'Active flag',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (promotion_id)
) COMMENT 'Validated promotions';

-- Silver coupon redemptions
CREATE TABLE IF NOT EXISTS coupon_redemptions (
    redemption_id           STRING        COMMENT 'Unique redemption identifier',
    customer_id             STRING        COMMENT 'Foreign key to silver.customers',
    promotion_id            STRING        COMMENT 'Foreign key to silver.promotions',
    order_id                STRING        COMMENT 'Foreign key to silver.orders',
    promo_code              STRING        COMMENT 'Promotional code',
    redemption_date         DATE          COMMENT 'Redemption date',
    discount_applied        DECIMAL(10,2) COMMENT 'Discount applied',
    _dq_passed              BOOLEAN       COMMENT 'Data quality validation passed',
    _processed_at           TIMESTAMP     COMMENT 'Silver processing timestamp',
    PRIMARY KEY (redemption_id)
) COMMENT 'Validated coupon redemptions';

-- =====================================================================
-- GOLD LAYER - Feature Engineering Tables
-- =====================================================================
USE SCHEMA gold;

-- Customer features - ML-ready feature table
CREATE TABLE IF NOT EXISTS customer_features (
    customer_id             STRING        COMMENT 'Unique customer identifier',
    -- RFM Features
    recency_days            INT           COMMENT 'Days since last order',
    frequency_orders        INT           COMMENT 'Total number of orders',
    monetary_value          DECIMAL(10,2) COMMENT 'Total spend',
    rfm_score               STRING        COMMENT 'Combined RFM score',
    -- Spending Features
    total_orders            INT           COMMENT 'Total orders count',
    total_spend             DECIMAL(10,2) COMMENT 'Total spend amount',
    avg_order_value         DECIMAL(10,2) COMMENT 'Average order value',
    min_order_value         DECIMAL(10,2) COMMENT 'Minimum order value',
    max_order_value         DECIMAL(10,2) COMMENT 'Maximum order value',
    std_order_value         DECIMAL(10,2) COMMENT 'Standard deviation of order values',
    -- Promotion Features
    promo_orders_count      INT           COMMENT 'Orders with promotions',
    promo_use_ratio         DECIMAL(5,4)  COMMENT 'Ratio of promo orders to total orders',
    total_promo_discount    DECIMAL(10,2) COMMENT 'Total discount from promotions',
    avg_promo_discount      DECIMAL(10,2) COMMENT 'Average discount per promo order',
    -- Loyalty Features
    loyalty_points          INT           COMMENT 'Current loyalty points',
    loyalty_tier            STRING        COMMENT 'Loyalty tier (Bronze, Silver, Gold, Platinum)',
    loyalty_tier_code       INT           COMMENT 'Numeric tier code (0=None, 1=Bronze, 2=Silver, 3=Gold, 4=Platinum)',
    loyalty_member_days     INT           COMMENT 'Days since loyalty membership',
    -- Product Affinity Features
    unique_products         INT           COMMENT 'Number of unique products purchased',
    unique_categories       INT           COMMENT 'Number of unique categories purchased',
    unique_brands           INT           COMMENT 'Number of unique brands purchased',
    top_category            STRING        COMMENT 'Most frequently purchased category',
    top_category_spend      DECIMAL(10,2) COMMENT 'Spend in top category',
    top_brand               STRING        COMMENT 'Most frequently purchased brand',
    -- Product Diversity Features
    category_diversity      DECIMAL(5,4)  COMMENT 'Shannon diversity index for categories',
    brand_diversity         DECIMAL(5,4)  COMMENT 'Shannon diversity index for brands',
    -- Store Features
    unique_stores           INT           COMMENT 'Number of unique stores visited',
    preferred_store         STRING        COMMENT 'Most frequently visited store',
    preferred_store_type    STRING        COMMENT 'Most frequently used store type',
    online_order_ratio      DECIMAL(5,4)  COMMENT 'Ratio of online orders to total',
    -- Engagement Features
    tenure_days             INT           COMMENT 'Days since customer signup',
    avg_days_between_orders DECIMAL(10,2) COMMENT 'Average days between orders',
    order_frequency         DECIMAL(10,4) COMMENT 'Orders per day (tenure-based)',
    has_address             BOOLEAN       COMMENT 'Whether customer has address on file',
    marketing_opt_in        BOOLEAN       COMMENT 'Marketing opt-in flag',
    -- Metadata
    feature_generation_time TIMESTAMP     COMMENT 'When features were generated',
    pipeline_run_id         STRING        COMMENT 'Pipeline run identifier',
    PRIMARY KEY (customer_id)
) COMMENT 'ML-ready customer feature table with RFM, loyalty, product affinity, and engagement metrics';

-- =====================================================================
-- END OF INTERMEDIATE TABLES SCHEMA
-- =====================================================================
