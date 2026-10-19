{#
  Деньги во всей платформе хранятся в копейках (Int64). Эти макросы — единственное
  место, где происходит перевод в рубли, чтобы формат не разъехался между
  витринами, Cube и вебом.
#}

{% macro minor_to_major(column) %}
    {{ column }} / 100.0
{% endmacro %}

{% macro money_major(column, alias) %}
    round({{ minor_to_major(column) }}, 2) AS {{ alias }}
{% endmacro %}

{#
  Скидка клиента в базисных пунктах. Формула должна совпадать с
  catalog-svc ApplyDiscount (services/catalog-svc/internal/store.go),
  иначе цена в заказе и маржа в витрине разойдутся на копейки.
#}
{% macro apply_discount(price_minor, discount_bp) %}
    {{ price_minor }} - intDiv({{ price_minor }} * {{ discount_bp }} + 5000, 10000)
{% endmacro %}
