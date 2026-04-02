/* 
Truy vấn 1: Thống kê tổng doanh thu (total_value) và số lượng sự kiện theo từng Khu vực (Zone).
Mục đích: Xác định những khu vực hoạt động năng động nhất và mang lại nguồn thu lớn nhất cho hệ thống.
Giá trị: Giúp doanh nghiệp tối ưu hóa nguồn lực và chiến lược kinh doanh tại các vùng trọng điểm.
*/
SELECT 
    zone_id, 
    COUNT(event_id) AS total_events, 
    SUM(total_value) AS revenue
FROM fact_events
GROUP BY zone_id
ORDER BY revenue DESC;

/* 
Truy vấn 2: Tính thời lượng trung bình (average duration) và số lượng người tham gia trung bình theo Loại sự kiện.
Mục đích: Hiểu đặc thù của từng loại danh mục sự kiện (ví dụ: sự kiện nào thường kéo dài hơn, sự kiện nào thu hút đông người hơn).
Giá trị: Hỗ trợ lập kế hoạch vận hành và dự báo tải hệ thống dựa trên loại hình dịch vụ.
*/
SELECT 
    event_type, 
    ROUND(AVG(duration), 2) AS avg_duration_seconds, 
    ROUND(AVG(passenger_count), 2) AS avg_passengers
FROM fact_events
GROUP BY event_type
ORDER BY avg_duration_seconds DESC;

