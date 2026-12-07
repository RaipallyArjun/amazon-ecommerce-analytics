-- Monthly revenue summary (column names match the `sales_data` table written by the ETL)
SELECT
    strftime('%Y-%m', Date)        AS SalesMonth,
    ROUND(SUM(Total_Sales), 2)     AS MonthlyRevenue,
    ROUND(SUM(Profit), 2)          AS MonthlyProfit,
    COUNT(DISTINCT Order_ID)       AS TotalOrders,
    COUNT(DISTINCT Customer_Name)  AS UniqueCustomers,
    ROUND(SUM(Total_Sales) * 1.0 / COUNT(DISTINCT Order_ID), 2) AS AvgOrderValue
FROM sales_data
GROUP BY SalesMonth
ORDER BY SalesMonth;
