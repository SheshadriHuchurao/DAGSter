-- One JSON object per order for the Northbeam POST /orders contract.
-- object_construct drops NULL entries, so an optional field is absent.

WITH changed_orders AS (
    SELECT
        order_id,
        customer_id,
        customer_email,
        time_of_purchase,
        currency,
        purchase_total,
        tax,
        shipping_cost,
        products,
        order_tags,
        refunds,
        discount_codes,
        discount_amount,
        customer_shipping_address,
        modified_at
    FROM {source_table}
    WHERE
        modified_at >= '{modified_after}'::TIMESTAMP_TZ
        -- A purchase is at 23:59:59 local time, so its local date is the
        -- purchase date.
        AND (
            -- A missing timestamp reaches the export, which names the order.
            -- A malformed timestamp fails the query.
            time_of_purchase IS NULL
            OR convert_timezone(
                '{timezone}', to_timestamp_tz(time_of_purchase)
            )::DATE >= '{history_start_date}'::DATE
        )
    -- A sample keeps the newest purchases before the aggregates read them.
    ORDER BY time_of_purchase DESC, order_id ASC
    LIMIT {max_orders}
),

product_values AS (
    SELECT
        o.order_id,
        product.value:id::STRING AS product_id,
        product.value:name::STRING AS product_name,
        product.value:quantity::FLOAT AS quantity,
        product.value:price::FLOAT * product.value:quantity::FLOAT AS revenue
    FROM changed_orders AS o,
        LATERAL flatten(input => o.products) AS product
),

-- Northbeam rejects a batch when refunds repeat a product id. The query
-- merges repeated ids in products and in refunds.
product_lines AS (
    SELECT
        order_id,
        product_id,
        max(product_name) AS product_name,
        -- A missing value on a merged line leaves the merged value missing.
        iff(count(quantity) = count(*), sum(quantity), NULL) AS quantity,
        iff(count(revenue) = count(*), sum(revenue), NULL) AS line_revenue
    FROM product_values
    GROUP BY order_id, product_id
),

merged_products AS (
    SELECT
        order_id,
        array_agg(
            object_construct(
                'id', product_id,
                'name', product_name,
                'quantity', quantity,
                -- A quantity-weighted mean keeps the order revenue the same.
                'price', line_revenue / nullif(quantity, 0)
            )
        ) AS products
    FROM product_lines
    GROUP BY order_id
),

-- refund_cost falls back to refund_amount on a line without it, because the
-- contract requires it.
refund_values AS (
    SELECT
        o.order_id,
        refund.value:product_id::STRING AS product_id,
        refund.value:quantity::FLOAT AS quantity,
        refund.value:refund_amount::FLOAT AS refund_amount,
        refund.value:refund_made_at::STRING AS refund_made_at,
        coalesce(
            refund.value:refund_cost::FLOAT,
            refund.value:refund_amount::FLOAT
        ) AS refund_cost
    FROM changed_orders AS o,
        LATERAL flatten(input => o.refunds) AS refund
),

-- A merged refund keeps its latest refund_made_at. A missing value on a
-- merged line leaves the merged value missing.
refund_lines AS (
    SELECT
        order_id,
        product_id,
        iff(count(quantity) = count(*), sum(quantity), NULL) AS quantity,
        iff(
            count(refund_amount) = count(*), sum(refund_amount), NULL
        ) AS refund_amount,
        iff(
            count(refund_cost) = count(*), sum(refund_cost), NULL
        ) AS refund_cost,
        iff(
            count(refund_made_at) = count(*), max(refund_made_at), NULL
        ) AS refund_made_at
    FROM refund_values
    GROUP BY order_id, product_id
),

-- Northbeam rejects a refund of a product that the order does not list. Only
-- refunds of listed products go out.
merged_refunds AS (
    SELECT
        r.order_id,
        array_agg(
            object_construct(
                'product_id', r.product_id,
                'quantity', r.quantity,
                'refund_amount', r.refund_amount,
                'refund_cost', r.refund_cost,
                'refund_made_at', r.refund_made_at
            )
        ) AS refunds
    FROM refund_lines AS r
    INNER JOIN product_lines AS p
        ON r.order_id = p.order_id AND r.product_id = p.product_id
    GROUP BY r.order_id
)

SELECT
    object_construct(
        'order_id', o.order_id,
        'customer_id', o.customer_id,
        -- The share holds a SHA-256 digest. The contract checks
        -- customer_email as an address, so the digest uses this key.
        'hashed_customer_email', o.customer_email,
        'time_of_purchase', o.time_of_purchase,
        'currency', o.currency,
        'purchase_total', o.purchase_total,
        'tax', o.tax,
        'shipping_cost', o.shipping_cost,
        'products', p.products,
        -- The contract needs unique tags. The share repeats tags.
        'order_tags', array_distinct(o.order_tags),
        'discount_codes', array_distinct(o.discount_codes),
        'discount_amount', o.discount_amount,
        'refunds', r.refunds,
        'customer_shipping_address', CASE
            WHEN o.customer_shipping_address IS NULL THEN NULL
            ELSE object_construct(
                -- The contract rejects an empty address1 or city. address2 is
                -- often empty. nullif leaves an empty field out.
                'address1', nullif(
                    trim(o.customer_shipping_address:address1::STRING), ''
                ),
                'address2', nullif(
                    trim(o.customer_shipping_address:address2::STRING), ''
                ),
                'city', nullif(
                    trim(o.customer_shipping_address:city::STRING), ''
                ),
                'state', o.customer_shipping_address:state,
                'zip', o.customer_shipping_address:zip,
                -- The contract needs alpha-3 codes. An unmapped code passes
                -- through, and the export then fails on it by name.
                'country_code', coalesce(
                    decode(
                        upper(
                            o.customer_shipping_address:country_code::STRING
                        ),
                        'US', 'USA',
                        'CA', 'CAN'
                    ),
                    o.customer_shipping_address:country_code::STRING
                )
            )
        END
    ) AS order_payload,
    to_varchar(
        convert_timezone('UTC', o.modified_at),
        'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'
    ) AS modified_at_utc
FROM changed_orders AS o
-- An order without products stays, so the export fails on it by name.
LEFT JOIN merged_products AS p ON o.order_id = p.order_id
LEFT JOIN merged_refunds AS r ON o.order_id = r.order_id;
