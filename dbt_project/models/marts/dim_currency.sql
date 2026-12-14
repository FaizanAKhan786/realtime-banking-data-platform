SELECT
    currency_code,
    currency_name,
    is_gcc_currency,
    decimal_precision
FROM (
    VALUES
        ('QAR', 'Qatari Riyal', TRUE, 2),
        ('AED', 'UAE Dirham', TRUE, 2),
        ('SAR', 'Saudi Riyal', TRUE, 2),
        ('INR', 'Indian Rupee', FALSE, 2),
        ('USD', 'US Dollar', FALSE, 2),
        ('EUR', 'Euro', FALSE, 2),
        ('GBP', 'British Pound', FALSE, 2)
) AS t(currency_code, currency_name, is_gcc_currency, decimal_precision)
