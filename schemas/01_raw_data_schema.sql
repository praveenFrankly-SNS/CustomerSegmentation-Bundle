-- =====================================================================
-- CUSTOMER SEGMENTATION BUNDLE
-- RAW DATA SCHEMA (BRONZE LAYER)
-- =====================================================================
-- Description: Complete schema definition for all raw operational data
--              sources ingested into the Bronze layer from PostgreSQL.
--              This represents the faithful replica of source systems.
-- =====================================================================

USE CATALOG cs_dev;
USE SCHEMA bronze;

-- =====================================================================
-- CUSTOMER DOMAIN TABLES
-- =====================================================================

-- Core customers table
CREATE TABLE IF NOT EXISTS customers (
    customer_id             STRING        COMMENT 'Unique customer identifier',
    first_name              STRING        COMMENT 'Customer first name',
    last_name               STRING        COMMENT 'Customer last name',
    email                   STRING        COMMENT 'Customer email address',
    phone                   STRING        COMMENT 'Customer phone number',
    date_of_birth           DATE          COMMENT 'Customer date of birth',
    gender                  STRING        COMMENT 'Customer gender (M, F, Other)',
    signup_date             DATE          COMMENT 'Date customer registered',
    customer_status         STRING        COMMENT 'Customer status (Active, Inactive, Churned)',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (customer_id)
) COMMENT 'Core customer profile and identity information';

-- Customer addresses table
CREATE TABLE IF NOT EXISTS customer_addresses (
    address_id              STRING        COMMENT 'Unique address identifier',
    customer_id             STRING        COMMENT 'Foreign key to customers',
    address_type            STRING        COMMENT 'Address type (Home, Work, Billing)',
    street_address          STRING        COMMENT 'Street address',
    city                    STRING        COMMENT 'City name',
    state_province          STRING        COMMENT 'State or province',
    postal_code             STRING        COMMENT 'Postal/ZIP code',
    country                 STRING        COMMENT 'Country name',
    is_default              BOOLEAN       COMMENT 'Whether this is default address',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (address_id)
) COMMENT 'Customer shipping and billing addresses';

-- Loyalty accounts table
CREATE TABLE IF NOT EXISTS loyalty_accounts (
    loyalty_account_id      STRING        COMMENT 'Unique loyalty account identifier',
    customer_id             STRING        COMMENT 'Foreign key to customers',
    loyalty_program         STRING        COMMENT 'Loyalty program name',
    membership_tier         STRING        COMMENT 'Membership tier (Bronze, Silver, Gold, Platinum)',
    points_balance          INT           COMMENT 'Current loyalty points balance',
    points_lifetime         INT           COMMENT 'Lifetime points earned',
    member_since            DATE          COMMENT 'Membership start date',
    tier_upgrade_date       DATE          COMMENT 'Last tier upgrade date',
    expiration_date         DATE          COMMENT 'Membership expiration date',
    status                  STRING        COMMENT 'Account status (Active, Suspended, Expired)',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (loyalty_account_id)
) COMMENT 'Customer loyalty program membership and points';

-- Customer preferences table
CREATE TABLE IF NOT EXISTS customer_preferences (
    preference_id           STRING        COMMENT 'Unique preference identifier',
    customer_id             STRING        COMMENT 'Foreign key to customers',
    preferred_channel       STRING        COMMENT 'Preferred communication channel (Email, SMS, Push)',
    preferred_language      STRING        COMMENT 'Preferred language',
    marketing_opt_in        BOOLEAN       COMMENT 'Marketing communications opt-in flag',
    newsletter_subscribed   BOOLEAN       COMMENT 'Newsletter subscription flag',
    sms_opt_in              BOOLEAN       COMMENT 'SMS notifications opt-in flag',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (preference_id)
) COMMENT 'Customer communication preferences and opt-ins';

-- =====================================================================
-- PRODUCT DOMAIN TABLES
-- =====================================================================

-- Product categories table
CREATE TABLE IF NOT EXISTS categories (
    category_id             STRING        COMMENT 'Unique category identifier',
    category_name           STRING        COMMENT 'Category name',
    parent_category_id      STRING        COMMENT 'Parent category ID for hierarchy',
    category_level          INT           COMMENT 'Hierarchy level (1=top, 2=sub, etc.)',
    description             STRING        COMMENT 'Category description',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (category_id)
) COMMENT 'Product category hierarchy';

-- Product brands table
CREATE TABLE IF NOT EXISTS brands (
    brand_id                STRING        COMMENT 'Unique brand identifier',
    brand_name              STRING        COMMENT 'Brand name',
    brand_description       STRING        COMMENT 'Brand description',
    country_of_origin       STRING        COMMENT 'Country where brand originates',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (brand_id)
) COMMENT 'Product brand master data';

-- Products table
CREATE TABLE IF NOT EXISTS products (
    product_id              STRING        COMMENT 'Unique product identifier',
    product_name            STRING        COMMENT 'Product name',
    product_description     STRING        COMMENT 'Product description',
    category_id             STRING        COMMENT 'Foreign key to categories',
    brand_id                STRING        COMMENT 'Foreign key to brands',
    sku                     STRING        COMMENT 'Stock keeping unit',
    price                   DECIMAL(10,2) COMMENT 'Product price',
    cost                    DECIMAL(10,2) COMMENT 'Product cost',
    is_active               BOOLEAN       COMMENT 'Whether product is active',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (product_id)
) COMMENT 'Product catalog master data';

-- =====================================================================
-- STORE DOMAIN TABLES
-- =====================================================================

-- Stores table
CREATE TABLE IF NOT EXISTS stores (
    store_id                STRING        COMMENT 'Unique store identifier',
    store_name              STRING        COMMENT 'Store name',
    store_type              STRING        COMMENT 'Store type (Physical, Online, Outlet)',
    address                 STRING        COMMENT 'Store address',
    city                    STRING        COMMENT 'Store city',
    state_province          STRING        COMMENT 'Store state/province',
    country                 STRING        COMMENT 'Store country',
    postal_code             STRING        COMMENT 'Store postal code',
    manager                 STRING        COMMENT 'Store manager name',
    phone                   STRING        COMMENT 'Store phone number',
    email                   STRING        COMMENT 'Store email',
    opening_date            DATE          COMMENT 'Store opening date',
    is_active               BOOLEAN       COMMENT 'Whether store is currently active',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (store_id)
) COMMENT 'Store location and details master data';

-- =====================================================================
-- SALES DOMAIN TABLES
-- =====================================================================

-- Orders table
CREATE TABLE IF NOT EXISTS orders (
    order_id                STRING        COMMENT 'Unique order identifier',
    customer_id             STRING        COMMENT 'Foreign key to customers',
    store_id                STRING        COMMENT 'Foreign key to stores',
    order_date              DATE          COMMENT 'Order date',
    order_time              TIMESTAMP     COMMENT 'Order timestamp',
    order_status            STRING        COMMENT 'Order status (Pending, Completed, Cancelled)',
    subtotal                DECIMAL(10,2) COMMENT 'Order subtotal before tax and discounts',
    tax_amount              DECIMAL(10,2) COMMENT 'Tax amount',
    discount_amount         DECIMAL(10,2) COMMENT 'Discount amount applied',
    total_amount            DECIMAL(10,2) COMMENT 'Final order total',
    promo_code              STRING        COMMENT 'Promotional code used',
    order_channel           STRING        COMMENT 'Order channel (Web, Mobile, In-Store)',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (order_id)
) COMMENT 'Customer order transaction headers';

-- Order items table
CREATE TABLE IF NOT EXISTS order_items (
    order_item_id           STRING        COMMENT 'Unique order item identifier',
    order_id                STRING        COMMENT 'Foreign key to orders',
    product_id              STRING        COMMENT 'Foreign key to products',
    quantity                INT           COMMENT 'Quantity ordered',
    unit_price              DECIMAL(10,2) COMMENT 'Unit price at time of order',
    discount_amount         DECIMAL(10,2) COMMENT 'Discount applied to this line item',
    line_total              DECIMAL(10,2) COMMENT 'Total for this line (quantity * unit_price - discount)',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (order_item_id)
) COMMENT 'Order line items detail';

-- Payments table
CREATE TABLE IF NOT EXISTS payments (
    payment_id              STRING        COMMENT 'Unique payment identifier',
    order_id                STRING        COMMENT 'Foreign key to orders',
    payment_method_id       STRING        COMMENT 'Foreign key to payment_methods',
    payment_date            DATE          COMMENT 'Payment date',
    payment_time            TIMESTAMP     COMMENT 'Payment timestamp',
    payment_amount          DECIMAL(10,2) COMMENT 'Payment amount',
    payment_status          STRING        COMMENT 'Payment status (Success, Failed, Pending)',
    transaction_id          STRING        COMMENT 'External payment gateway transaction ID',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (payment_id)
) COMMENT 'Payment transaction records';

-- =====================================================================
-- REFERENCE DATA TABLES
-- =====================================================================

-- Payment methods reference table
CREATE TABLE IF NOT EXISTS payment_methods (
    payment_method_id       STRING        COMMENT 'Unique payment method identifier',
    payment_method_name     STRING        COMMENT 'Payment method name (Credit Card, PayPal, etc.)',
    payment_type            STRING        COMMENT 'Payment type (Card, Digital Wallet, Cash)',
    is_active               BOOLEAN       COMMENT 'Whether method is currently active',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (payment_method_id)
) COMMENT 'Payment method reference data';

-- =====================================================================
-- MARKETING DOMAIN TABLES
-- =====================================================================

-- Marketing campaigns table
CREATE TABLE IF NOT EXISTS campaigns (
    campaign_id             STRING        COMMENT 'Unique campaign identifier',
    campaign_name           STRING        COMMENT 'Campaign name',
    campaign_type           STRING        COMMENT 'Campaign type (Email, SMS, Social, Display)',
    start_date              DATE          COMMENT 'Campaign start date',
    end_date                DATE          COMMENT 'Campaign end date',
    target_segment          STRING        COMMENT 'Target customer segment',
    budget                  DECIMAL(10,2) COMMENT 'Campaign budget',
    status                  STRING        COMMENT 'Campaign status (Draft, Active, Completed, Cancelled)',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (campaign_id)
) COMMENT 'Marketing campaign master data';

-- Promotions table
CREATE TABLE IF NOT EXISTS promotions (
    promotion_id            STRING        COMMENT 'Unique promotion identifier',
    promotion_name          STRING        COMMENT 'Promotion name',
    promotion_type          STRING        COMMENT 'Promotion type (Percentage, Fixed Amount, BOGO)',
    discount_value          DECIMAL(10,2) COMMENT 'Discount value',
    min_purchase_amount     DECIMAL(10,2) COMMENT 'Minimum purchase amount to qualify',
    start_date              DATE          COMMENT 'Promotion start date',
    end_date                DATE          COMMENT 'Promotion end date',
    promo_code              STRING        COMMENT 'Promotional code',
    max_uses                INT           COMMENT 'Maximum number of uses allowed',
    is_active               BOOLEAN       COMMENT 'Whether promotion is currently active',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    updated_at              TIMESTAMP     COMMENT 'Record last update timestamp',
    PRIMARY KEY (promotion_id)
) COMMENT 'Promotional offers and discounts';

-- Coupon redemptions table
CREATE TABLE IF NOT EXISTS coupon_redemptions (
    redemption_id           STRING        COMMENT 'Unique redemption identifier',
    customer_id             STRING        COMMENT 'Foreign key to customers',
    promotion_id            STRING        COMMENT 'Foreign key to promotions',
    order_id                STRING        COMMENT 'Foreign key to orders',
    promo_code              STRING        COMMENT 'Promotional code used',
    redemption_date         DATE          COMMENT 'Redemption date',
    discount_applied        DECIMAL(10,2) COMMENT 'Discount amount applied',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    PRIMARY KEY (redemption_id)
) COMMENT 'Coupon and promotion redemption tracking';

-- =====================================================================
-- END OF RAW DATA SCHEMA
-- =====================================================================
