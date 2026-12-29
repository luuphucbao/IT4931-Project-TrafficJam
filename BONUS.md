# Phần chuẩn bị riêng của Minh (`202400059` — Trụ cột 3)

Dùng kèm lời thuyết trình Lượt 1 và Lượt 4 trong [KICH_BAN_THUYET_TRINH_CHI_TIET_IT4931_NHOM5.md](KICH_BAN_THUYET_TRINH_CHI_TIET_IT4931_NHOM5.md).

### A. Bản đồ liên kết với các phần khác

| Hướng | Thứ được chuyển | Minh hoặc bạn nhận dùng để làm gì | Nếu thiếu hoặc sai thì sao |
| :--- | :--- | :--- | :--- |
| **Bảo → Minh** | HDFS, cụm Spark 3.5, Parquet phân vùng theo tháng | Đọc 39,04 triệu chuyến và chạy ba job lô | Không có cụm thì còn nhánh DuckDB cục bộ, cùng công thức |
| **Hùng Anh → Minh** | Taxi sạch, có sẵn `avg_speed_kmh`, `hour_of_day`, `day_of_week` | Đầu vào cho IQR, SRI, trung bình trượt và O–D | Chuyến lỗi, ví dụ dưới 60 giây hay trên 150 km/h, sẽ làm lệch phân vị |
| **Hùng Anh → Minh** | `p02_taxi_zone_centroids.json`: tên, quận, tâm của 263 vùng | Gắn quận cho từng chuyến, bù ô thưa theo quận | Khóa phải là `objectid`, nếu không bảng ngưỡng hụt 72 ô |
| **Hùng Anh → Minh** | Thời tiết đã đổi sang giờ New York | Ghép theo ngày và giờ | Lệch 4–5 tiếng, mưa chiều thành mưa tối |
| **Hùng Anh → Minh** | Tai nạn đã khôi phục quận | Ghép theo ngày, giờ và quận | Vụ nào thiếu quận thì không ghép được |
| **Minh → Hiếu** | `p03_congestion_iqr_matrix.parquet`, 6.312 dòng | Luồng Spark tra ngưỡng theo khu vực và `pickup_hour` | Rơi về ngưỡng mặc định 12 km/h, Midtown giờ cao điểm sẽ bị báo kẹt liên tục |
| **Minh → Hiếu** | PostgreSQL: ngưỡng, hồ sơ quận, chuỗi ngày | Tab 3: dải phân vị, bản đồ nhiệt SRI, ngày bất thường | Backend tự chuyển sang đọc `reports/`, 30 giây sau thử lại |
| **Minh → Hiếu** | PostgreSQL: 148 tuyến O–D | Tab 1: 10 tuyến đông nhất, lọc được theo quận | Như trên |
| **Minh → Hiếu** | `p03_weather_traffic_crash_correlation.json` | Tab 3: tác động của mưa lớn | Biểu đồ này đọc tệp JSON, không đọc bảng PostgreSQL |

### B. Lời trả lời Câu 5 và Câu 7

**Câu 5. Vận tốc trung bình tính theo vùng đa giác hay theo tọa độ hành chính?**

> "Dạ thưa cô, tính theo vùng đa giác của TLC ạ. Bộ Yellow Taxi 2024 không có tọa độ GPS, vì TLC đã ẩn tọa độ từ năm 2016 để bảo vệ quyền riêng tư. Mỗi chuyến chỉ còn mã vùng đón và mã vùng trả, từ 1 đến 263, khớp một–một với 263 đa giác.
>
> Nhóm tính qua hai bước. Bước một, tính vận tốc của từng chuyến: quãng đường tính bằng dặm nhân 1,60934 để đổi ra km, rồi chia cho thời gian từ lúc đón tới lúc trả. Ví dụ một chuyến 2 dặm đi hết 12 phút thì vận tốc khoảng 16,1 km/h. Bước hai, gom các chuyến theo **vùng đón** và **giờ đón**. Nhánh lô lấy các phân vị, nhánh luồng lấy trung vị trong cửa sổ 5 phút. Hai nhánh gom cùng một khóa nên mới so được với nhau.
>
> Tên quận chỉ là nhãn tra từ mã vùng, dùng khi cần tổng hợp. Tâm của đa giác dùng để đặt điểm trên bản đồ, không tham gia tính vận tốc.
>
> Cách này có một hạn chế. Vận tốc là trung bình của cả hành trình. Một chuyến từ Midtown ra JFK vẫn được tính cho Midtown, dù phần lớn quãng đường nằm ngoài vùng đó. Dữ liệu không ghi lộ trình nên nhóm không tách nhỏ hơn được. Vì vậy, nói chính xác thì con số này là vận tốc của các chuyến xuất phát từ vùng đó, không phải tốc độ trên từng con đường trong vùng."

*Mở mã nếu cô hỏi: [spark_taxi_etl.py:448](src/02_nosql_elasticsearch_etl/spark_taxi_etl.py#L448) cho nhánh lô, [spark_streaming_pipeline.py:360](src/04_streaming_dashboard/spark_streaming_pipeline.py#L360) cho nhánh luồng.*

**Câu 7. Taxi dùng 263 đa giác, thời tiết dùng tọa độ điểm: hai nguồn có cùng hệ quy chiếu không, khớp thế nào?**

> "Dạ, em xin tách ra hai loại hệ quy chiếu ạ.
>
> **Về không gian**, hai nguồn cùng dùng kinh độ, vĩ độ chuẩn WGS84. Nhưng nhóm không ghép chúng theo không gian. Điểm lưới thời tiết nằm ở phía tây sông Hudson, ngoài cả 263 đa giác, cách vùng gần nhất khoảng 3,21 km. Nếu làm phép ghép điểm trong đa giác thì ra 0 dòng.
>
> **Về thời gian**, ban đầu hai nguồn lệch nhau. Taxi ghi giờ New York, thời tiết ghi giờ GMT, chênh 4 tiếng vào mùa hè và 5 tiếng vào mùa đông. Nhóm đổi thời tiết sang giờ New York, rồi ghép theo **ngày và giờ**. Mỗi giờ có một giá trị thời tiết, áp chung cho mọi quận.
>
> Em lấy một ví dụ thật. Lúc **15 giờ ngày 6 tháng 8 năm 2024** có mưa 17,3 mm một giờ. Trong tệp gốc, dòng này ghi là 19 giờ GMT. Mùa hè lùi 4 tiếng thì thành 15 giờ. Khi ghép, cùng giá trị 17,3 mm được gắn cho Manhattan với 5.618 chuyến, vận tốc 12,65 km/h và 2 vụ tai nạn. Queens cũng nhận giá trị đó, với 459 chuyến, 27,91 km/h và 5 vụ tai nạn. Nếu quên đổi múi giờ, cơn mưa này sẽ rơi vào nhóm 19 giờ tối.
>
> Hạn chế là cách này coi cả thành phố có cùng một thời tiết, trong khi mưa dông có thể chỉ trút xuống một quận. Vì vậy nhóm đã chạy thử với 8 điểm. Tương quan giữa mưa và vận tốc vẫn rất yếu, −0,0370, nên nhóm giữ bản một điểm và ghi rõ hạn chế này trong báo cáo."

*Bổ sung nếu cô hỏi mưa đó ảnh hưởng ra sao: trung bình cả năm của Manhattan lúc 15h là 13,26 km/h, hôm đó là 12,65, chậm hơn khoảng 4,6%.*

### C. Các câu dễ bị hỏi vặn

| Câu hỏi | Ý trả lời |
| :--- | :--- |
| **Vì sao hệ số 0,5? Có thử hệ số khác không?** | Hệ số 1,5 của Tukey làm ngưỡng tụt sát sàn 3 km/h ở Manhattan, thấy ngay trên `Figure 5`. Nhóm chọn 0,5 theo lập luận đó và **chưa quét nhiều hệ số để so**. Hướng làm tiếp là thử vài giá trị rồi xem số cảnh báo thay đổi ra sao. |
| **Vì sao ô thưa lấy mốc 30 chuyến?** | Đây là mốc cỡ mẫu tối thiểu hay dùng trong thống kê. Nhóm chưa khảo sát mốc khác. Các ô này chiếm chưa tới 0,12% số chuyến. |
| **Bù theo quận có luôn đáng tin không?** | Không hẳn. Quận EWR chỉ có một vùng là sân bay Newark, cả năm 238 chuyến, giờ nào cũng dưới 30, nên mượn mức quận cũng là mượn chính nó. Staten Island có 7 khung giờ mà cả quận chưa đủ 30 chuyến. Bù bảo đảm ô nào cũng có ngưỡng, không bảo đảm ngưỡng ở hai nơi này chính xác. |
| **Vì sao không tách ngày thường và cuối tuần?** | Khác biệt là có thật: Manhattan 7–9h sáng ngày thường 15,71 km/h, cuối tuần 22,92 km/h. Tách ra thì thành 12.624 ô và số ô thưa tăng. Nhóm giữ 6.312 ô, chấp nhận ngưỡng sáng cuối tuần kém nhạy hơn. Đây là hướng cải tiến đầu tiên. |
| **Chê trung bình mà SRI và `MA` vẫn dùng trung bình?** | Hai việc khác nhau. Ngưỡng cảnh báo cần chịu được ngoại lai ở từng ô nhỏ nên dùng phân vị. SRI và `MA` mô tả xu hướng chung trên mẫu lớn: ở Manhattan, giờ vắng nhất cũng có gần 190 nghìn chuyến; toàn thành phố, ngày vắng nhất có hơn 51 nghìn chuyến. Dữ liệu cũng đã lọc bỏ vận tốc ngoài khoảng 0,5–150 km/h. Dùng trung vị cho SRI cũng hợp lý, nhóm chưa làm. |
| **Cache chậm như vậy, sao job lô vẫn gọi `.cache()`?** | Đúng là cả ba job vẫn còn lệnh này: [IQR dòng 287](src/03_spark_batch_analytics/spark_iqr_congestion_detector.py#L287), [đa chiều dòng 252](src/03_spark_batch_analytics/spark_multidim_analytics.py#L252), [O–D dòng 245](src/03_spark_batch_analytics/spark_trend_and_od_matrix.py#L245). Con số 9 phút 59 giây là đo khi còn cache. Nhóm chưa bỏ và chưa đo lại. Hướng sửa là chỉ chọn cột cần dùng trước khi cache, hoặc bỏ hẳn. |
| **Có bằng chứng cache tràn đĩa và dọn rác nhiều không?** | Nhóm lưu thời gian chạy và kế hoạch truy vấn, chưa lưu số liệu tràn đĩa và GC từ Spark UI. Phần giải thích dựa trên phép tính 434 MB bộ nhớ so với khoảng 1,25 GB dữ liệu. |
| **Tương quan lưu lượng–tai nạn có nghĩa đông xe thì nhiều tai nạn?** | Chưa kết luận được. Spearman là **+0,1724**, còn Pearson là **−0,0299**, trái dấu nhau. Manhattan có gần 90% số chuyến taxi nhưng chỉ khoảng 1,65 vụ mỗi giờ, thấp hơn mức chung 2,23 vụ mỗi ô, nên kéo tương quan tuyến tính xuống. Taxi cũng không đại diện cho toàn bộ xe trên đường. |
| **p-value rất nhỏ, sao vẫn nói tương quan yếu?** | p-value nhỏ vì có hơn 35 nghìn ô. Nó chỉ cho biết tương quan khác 0, không cho biết mạnh hay yếu. ρ = −0,0272 bình phương lên chưa tới 0,1%. |
| **175 ô mưa to là bao nhiêu giờ?** | Mỗi giờ mưa được đếm một lần cho mỗi quận có chuyến, nên số giờ mưa to thật chỉ vài chục giờ trong năm. Mẫu này nhỏ. |
| **Ghép ba nguồn có làm mất chuyến nào không?** | Có, rất ít. Bảng ghép có 39.019.801 chuyến, ít hơn dữ liệu sạch 19.056 chuyến. Tệp thời tiết dừng ở 23h GMT ngày 31/12/2024, tức 18h ở New York, nên 5 giờ cuối năm không có thời tiết để ghép. |
| **Tuyến đông nhất dài 1,05 dặm, đi 7,37 phút, chia ra 13,8 km/h, sao ghi 15,53?** | 15,53 là trung bình vận tốc của từng chuyến, không phải tổng quãng đường chia tổng thời gian. Hai phép tính cho kết quả khác nhau. Nhóm dùng cách thứ nhất vì ngưỡng cũng lập từ vận tốc từng chuyến. |
| **Hàm cửa sổ `MA` không có `partitionBy`, có dồn về một máy không?** | Có, nhưng lúc đó dữ liệu đã gom còn 366 dòng nên không đáng kể. Phần nặng là gom 39 triệu chuyến theo ngày thì vẫn chạy phân tán. |
| **Ngưỡng tính từ năm 2024, sang năm khác còn đúng không?** | Phải chạy lại nhánh lô với dữ liệu mới. Ngưỡng nằm trong một tệp riêng, nên chỉ cần thay tệp rồi khởi động lại job luồng, không phải sửa mã. Đây là một lý do chọn Lambda. |
| **Bảng thời tiết–tai nạn trong PostgreSQL ai dùng?** | Hiện dùng để truy vấn SQL trực tiếp. Biểu đồ mưa ở Tab 3 đọc tệp JSON tổng hợp vì chỉ cần vài con số. Backend đọc bốn bảng còn lại. |

### D. Cách đọc số và thuật ngữ khi nói

| Trên giấy | Nên nói |
| :--- | :--- |
| 43.350.066 | "hơn 43,35 triệu"; đọc đủ khi cô hỏi số chính xác |
| 6.312 | "sáu nghìn ba trăm mười hai" |
| IQR, $Q_1$, $Q_3$ | "khoảng tứ phân vị", "quy một", "quy ba" |
| $\rho = -0{,}0272$ | "rô bằng âm không phẩy không hai bảy" |
| $\epsilon = 10^{-4}$ | "sai số một phần mười nghìn" |
| 0,13× | "chỉ bằng 0,13 lần", hoặc "chậm hơn khoảng bảy lần rưỡi" |
| O–D | "ma trận điểm đi, điểm đến" |
| SRI | "chỉ số giảm tốc" |
| Greenwald–Khanna, Tukey | "Grin-guôn Khan-na", "Tu-ki" |
| 5 mm/h | "năm mi-li-mét một giờ" |

### E. Bản nói gọn khi thiếu thời gian

Phần nào ghi "nói đủ" thì đọc nguyên trong Lượt 1 hoặc Lượt 4. Phần còn lại thay bằng câu ở cột bên phải.

| Phần | Khi thiếu thời gian |
| :--- | :--- |
| **Mở đầu** | Nói đủ ba đoạn đầu, bỏ bốn gạch đầu dòng: "Phần tóm tắt số liệu nằm trong hộp ở trang 1, em xin phép đi thẳng vào Phần 1 ạ." |
| **1.1** | "Hệ thống phải vừa quét lịch sử 41,17 triệu chuyến, vừa cảnh báo trong vài phút. Nhóm phục vụ ba kịch bản: xem xu hướng, cảnh báo điểm nóng, và truy vết theo tai nạn, thời tiết." |
| **1.2** | "Nhóm có 43,35 triệu bản ghi từ taxi, tai nạn, thời tiết và bản đồ 263 vùng. Bốn nguồn nối với nhau bằng hai khóa: vùng taxi và giờ New York." |
| **1.3** | Nói đủ ràng buộc thứ hai. Ba ràng buộc kia: "Yêu cầu vừa lô vừa luồng dẫn tới Lambda, yêu cầu giải thích được dẫn tới IQR, máy 16 GB dẫn tới chia profile Docker." |
| **1.4** | Nói đủ lỗi múi giờ và lỗi giờ đón. Hai lỗi kia: "Tai nạn thiếu quận và GeoJSON trùng mã thì bạn Hùng Anh sẽ trình bày cách sửa." |
| **3.3, Điểm 1** | Nói đủ. Đây là phần giải thích vì sao chọn phương pháp này. |
| **3.3, Điểm 2** | "Nhóm dùng `percentile_approx` nên không phải giữ hết dữ liệu trong bộ nhớ, lệch trung bình 0,0558 km/h ở trung vị. Có 1.494 ô ít hơn 30 chuyến thì mượn mức của quận cùng giờ, nên bảng đủ 6.312 dòng." |
| **3.3, Điểm 3** | Nói đủ SRI và đoạn mưa. Hai kết quả kia: "`MA_7` và `MA_28` khử nhịp tuần để thấy xu hướng, ma trận O–D cho thấy 86,9% chuyến nằm trong một quận." |
| **3.3, Điểm 4** | Nói đủ hai đoạn đầu về cache. PostgreSQL: "Năm bảng kết quả nhỏ được ghi vào PostgreSQL bằng lệnh upsert, chạy lại không sinh dòng trùng." |
