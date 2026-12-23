# Entity Relationship Diagram (Fish Market Sales)

```mermaid
erDiagram
    customers ||--o{ orders : places
    orders ||--o{ order_items : contains
    fish ||--o{ order_items : "sold in"

    customers {
        int customer_id PK
        string customer_name
        string email
        string phone
    }
    orders {
        int order_id PK
        int customer_id FK
        date order_date
        string sales_channel
        string store
        string payment_method
        string notes
    }
    order_items {
        int order_item_id PK
        int order_id FK
        int fish_id FK
        int quantity
        decimal unit_price
        decimal discount
        decimal line_total
    }
    fish {
        int fish_id PK
        string fish_name
        decimal unit_price
        date price_from
        date price_to
        boolean is_current
    }


## Grain Statements

* **`silver_customers`:** One row per unique customer identity (resolved via the 5-tier identity rule: Name+Email → Name+Phone → Name+Postcode → Unique Name → Unlinked).
* **`silver_fish`:** One row per unique fish species and unit price version (SCD Type 2: `price_from` to `price_to`).
* **`silver_orders`:** One row per unique order (`order_id`).
* **`silver_order_items`:** One row per line item on an order (including negative-quantity refund lines flagged with `is_refund = true`).
