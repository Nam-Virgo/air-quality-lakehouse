# Air Quality Data Lakehouse

Hệ thống Data Lakehouse phục vụ thu thập, xử lý, phân tích và dự báo chất lượng không khí tại Việt Nam. Dự án triển khai kiến trúc Bronze – Silver – Gold trên MinIO và Delta Lake, sử dụng Apache Spark để xử lý dữ liệu, Apache Airflow để tự động hóa quy trình, XGBoost để dự báo PM2.5 và Power BI để trực quan hóa kết quả.

Hệ thống được triển khai bằng Docker Compose, với phạm vi dữ liệu gồm **69 địa điểm**, trong đó có 63 địa điểm đại diện cho các tỉnh, thành phố và 6 vị trí trạm quan trắc OpenAQ.

## 1. Kiến trúc hệ thống

```mermaid
flowchart TD
    A["OpenWeatherMap<br/>Dữ liệu ô nhiễm"] --> B1["Bronze: Ô nhiễm"]
    B["Open-Meteo<br/>Khí tượng lịch sử"] --> B2["Bronze: Khí tượng"]
    C["OpenAQ<br/>Số đo tại trạm"] --> B3["Bronze: Số đo"]

    B1 --> S1["Silver: Ô nhiễm theo giờ"]
    B2 --> S2["Silver: Khí tượng chuẩn hóa"]
    B3 --> S3["Silver: Số đo tại trạm"]

    S1 --> G1["Gold: Chất lượng không khí theo giờ"]
    S2 --> G1
    G1 --> G2["Gold: Tổng hợp theo ngày"]

    G1 --> M["XGBoost: Dự báo PM2.5 trọn ngày"]
    WX["Open-Meteo<br/>Bản tin khí tượng dự báo"] --> M
    M --> G3["Gold: Kết quả ba mô hình"]

    G1 --> E["Đánh giá dự báo"]
    S3 --> E
    G3 --> E

    G1 --> X["Xuất CSV"]
    G2 --> X
    G3 --> X
    E --> X
    X --> P["Power BI"]

    AF["Apache Airflow"] -. Điều phối .-> B1
    AF -. Điều phối .-> B2
    AF -. Điều phối .-> B3
    AF -. Điều phối .-> M
```

- **MinIO và Delta Lake:** lưu trữ dữ liệu theo các tầng và quản lý giao dịch cập nhật bảng Delta.
- **Apache Spark:** thu thập, làm sạch, chuẩn hóa, kết hợp dữ liệu và xây dựng đặc trưng cho mô hình.
- **Apache Airflow:** lập lịch, điều phối các tác vụ, theo dõi trạng thái và thử lại khi gặp lỗi.
- **XGBoost:** dự báo nồng độ PM2.5 theo từng địa điểm và giờ đích.
- **Power BI:** khai thác dữ liệu đã xử lý thông qua các tệp CSV.

## 2. Công nghệ sử dụng

| Thành phần | Công nghệ |
| --- | --- |
| Xử lý dữ liệu | Apache Spark 4.0.1, PySpark |
| Định dạng bảng | Delta Lake 4.0.1 |
| Kho lưu trữ đối tượng | MinIO (tương thích S3) |
| Điều phối quy trình | Apache Airflow 3.3.1 |
| Cơ sở dữ liệu siêu dữ liệu Airflow | PostgreSQL 17.11 |
| Học máy | XGBoost, pandas, NumPy |
| Khảo sát và kiểm thử | JupyterLab |
| Truy vấn SQL | Spark SQL Thrift Server |
| Trực quan hóa | Power BI Desktop |
| Triển khai | Docker Compose |

## 3. Nguồn dữ liệu

| Nguồn | Dữ liệu | Mục đích sử dụng |
| --- | --- | --- |
| [OpenWeatherMap Air Pollution API](https://openweathermap.org/api/air-pollution) | AQI, PM2.5, PM10 và các chất ô nhiễm theo giờ | Phân tích chất lượng không khí và xây dựng nhãn dự báo PM2.5 |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | Nhiệt độ, độ ẩm, gió và các biến khí tượng lịch sử | Kết hợp dữ liệu theo giờ, phân tích và huấn luyện mô hình |
| [Open-Meteo Single Runs API](https://open-meteo.com/en/docs/single-runs-api) | Bản tin khí tượng dự báo theo lượt khởi tạo | Huấn luyện và suy luận với khí tượng dự báo |
| [OpenAQ](https://docs.openaq.org/) | Số đo chất lượng không khí tại các trạm | Đối chiếu độc lập kết quả dự báo |

Dữ liệu OpenWeatherMap theo tọa độ không được xem là tương đương hoàn toàn với số đo trực tiếp từ trạm OpenAQ.

## 4. Tổ chức dữ liệu theo kiến trúc Lakehouse

Các bảng Delta được lưu trong bucket `air-quality` của MinIO, với đường dẫn gốc `s3a://air-quality/`.

| Tầng | Đường dẫn tương đối | Nội dung |
| --- | --- | --- |
| Bronze | `bronze/openweather_air_pollution` | Dữ liệu ô nhiễm |
| Bronze | `bronze/open_meteo_weather` | Dữ liệu khí tượng |
| Bronze | `bronze/air_quality` | Dữ liệu cảm biến OpenAQ |
| Silver | `silver/openweather_air_pollution` | Ô nhiễm đã chuẩn hóa trên trục giờ |
| Silver | `silver/open_meteo_weather` | Khí tượng và cờ chất lượng |
| Silver | `silver/openaq_air_quality` | Số đo trạm đã chuẩn hóa |
| Gold | `gold/air_quality_hourly` | Dữ liệu ô nhiễm và khí tượng theo địa điểm, giờ |
| Gold | `gold/air_quality_daily` | Dữ liệu tổng hợp theo địa điểm, ngày Việt Nam |
| Gold | `gold/pm25_full_day_<variant>_hourly` | Ba bảng kết quả dự báo trọn ngày |

Tên bảng dự báo có thể kết thúc bằng `_hourly_v2` nếu sử dụng phiên bản chuyển đổi lược đồ trước đó. Kiểm tra biến `TABLES` trong `pm25_full_day.py` để xác định đường dẫn thực tế.

### 4.1. Cập nhật gia tăng và chất lượng dữ liệu

- Lưu mốc thời gian UTC, đồng thời tạo các trường ngày và giờ theo múi giờ Việt Nam (`Asia/Ho_Chi_Minh`).
- Sử dụng Delta `MERGE` để cập nhật theo khóa, hạn chế phát sinh bản ghi trùng khi chạy lại.
- Bổ sung dòng biểu diễn giờ thiếu và cờ `is_missing_record`, không tự thay giá trị PM2.5 thiếu bằng 0.
- Kiểm tra dữ liệu khí tượng bằng cờ `weather_quality_ok`.
- Ghi các giờ OpenWeatherMap chờ nạp bù vào `bronze/openweather_air_pollution_pending_hours` khi truy vấn không thành công.
- Tính PM2.5 trung bình theo ngày từ các giá trị khác NULL, đồng thời giữ `hours_with_pm25` để đánh giá độ đầy đủ.
- Kiểm tra lược đồ, khóa, miền giá trị, khoảng thời gian thiếu và tính nhất quán giữa các tầng bằng notebook.

Trong đợt khảo sát phục vụ tiểu luận, hệ thống xác định được 44.424 cặp địa điểm và giờ không có bản ghi OpenWeatherMap tại nguồn. Đây là kết quả của đợt khảo sát, không phải số lượng cố định của hệ thống.

## 5. Dự báo PM2.5 bằng XGBoost

Pipeline hiện tại dự báo 24 giờ của một ngày Việt Nam bằng ba phương án:

| Phương án | Dữ liệu huấn luyện | Dữ liệu suy luận |
| --- | --- | --- |
| `hybrid` | PM2.5 lịch sử và đặc trưng thời gian | PM2.5 lịch sử và đặc trưng thời gian |
| `forecast_weather` | Đặc trưng PM2.5 và bản tin khí tượng dự báo đã lưu | Đặc trưng PM2.5 và khí tượng dự báo |
| `historical_weather` | Đặc trưng PM2.5 và khí tượng lịch sử | Đặc trưng PM2.5 và khí tượng dự báo |

Phương án Hybrid kết hợp XGBoost với cơ chế lựa chọn phương pháp dự báo cơ sở theo cấu hình mô hình. Hai phương án sử dụng khí tượng lấy bản tin được khởi tạo lúc 06:00 UTC của ngày trước ngày đích.

Dữ liệu được chia theo thứ tự thời gian thành tập huấn luyện, xác thực và kiểm tra. Ba phương án được so sánh trên các khóa dữ liệu chung. Hệ thống lưu thời điểm tạo dự báo thực tế, phiên bản Gold và mã định danh mô hình để hỗ trợ truy vết.

Các mô hình hiện tại được lưu tại:

```text
models/pm25_full_day/
├── hybrid/
│   ├── model.json
│   └── metadata.json
├── forecast_weather/
│   ├── model.json
│   └── metadata.json
├── historical_weather/
│   ├── model.json
│   └── metadata.json
└── metrics_common_test.csv
```

### 5.1. Kết quả thực nghiệm

Đối chiếu với dữ liệu PM2.5 lịch sử của OpenWeatherMap ngày 11/12/2026 trên cùng 1.656 cặp địa điểm và giờ đích (69 địa điểm × 24 giờ):

| Phương án | MAE (µg/m³) | RMSE (µg/m³) | Bias (µg/m³) |
| --- | ---: | ---: | ---: |
| Hybrid | 4,413 | 6,840 | −2,811 |
| Khí tượng dự báo | 6,098 | 9,405 | −5,235 |
| Khí tượng lịch sử | **3,976** | **5,940** | −0,901 |

Trong phép đối chiếu riêng với OpenAQ từ 08/12 đến 11/12/2026, có 437 cặp trạm và giờ chung tại 5 trạm. MAE của Hybrid, khí tượng dự báo và khí tượng lịch sử lần lượt là 17,998; 17,186 và 18,043 µg/m³.

**Lưu ý:** Hai phép đánh giá khác nhau về nguồn tham chiếu và phạm vi dữ liệu. Hệ thống chạy vào buổi sáng nên một số giờ đích đã qua lúc tạo dự báo. Chỉ 828/1.656 cặp trong lần đối chiếu OpenWeatherMap có giờ đích sau thời điểm tạo dự báo. Các số liệu trên là kết quả thực nghiệm, không đại diện cho độ chính xác dự báo trước trong mọi điều kiện.

## 6. Điều phối với Apache Airflow

### 6.1. Quy trình cập nhật Lakehouse

```text
Bronze OpenAQ → Bronze Open-Meteo → Bronze OpenWeatherMap
       → Silver OpenAQ → Silver Open-Meteo → Silver OpenWeatherMap
       → Gold theo giờ → Gold theo ngày
```

Các tác vụ chạy theo thứ tự phụ thuộc. Khi một tác vụ thất bại, cần kiểm tra nhật ký, độ đầy đủ của dữ liệu và danh sách giờ chờ nạp bù trước khi chạy lại.

### 6.2. Quy trình dự báo và xuất dữ liệu

DAG `pm25_full_day_daily`, được định nghĩa trong `pm25_full_day_dag.py`, chạy hằng ngày lúc 10:05 theo giờ Việt Nam:

1. Tạo dự báo PM2.5 trọn ngày cho ngày hiện tại bằng ba phương án.
2. Kiểm tra điều kiện đánh giá.
3. Đánh giá kết quả dự báo của ngày hôm trước.
4. Xuất dữ liệu lịch sử và kết quả dự báo để Power BI sử dụng.

DAG sử dụng `SparkSubmitOperator`, cơ chế thử lại, `catchup=False` và `max_active_runs=1`. Cần có dữ liệu Gold và các mô hình đã huấn luyện trước khi chạy.

## 7. Cấu trúc dự án

Cấu trúc thư mục chính (vị trí từng tệp xử lý có thể được phân nhóm khác nhau trong `scripts/` và `src/`):

```text
air-quality-lakehouse-docker/
├── docker-compose.yml
├── docker/                 # Dockerfile cho các dịch vụ
├── config/                 # Cấu hình Spark và Airflow
├── dags/                   # Định nghĩa DAG
├── scripts/                # Chương trình ETL, dự báo và xuất CSV
├── src/                    # Mã nguồn hỗ trợ
├── notebooks/              # Khảo sát, kiểm tra và thử nghiệm
├── models/
│   └── pm25_full_day/      # Ba mô hình dự báo hiện tại
├── data/                   # Tệp xuất và cache khí tượng
├── jars/                   # Thư viện Spark, Delta Lake và S3A
└── README.md
```

### Các tệp xử lý chính

| Nhóm | Tệp |
| --- | --- |
| Bronze | `bronze_openweather_initial.py`, `bronze_open_meteo_initial.py`, `bronze_openaq_initial.py` và các tệp cập nhật gia tăng tương ứng |
| Silver | `silver_openweather_initial.py`, `silver_open_meteo_initial.py`, `silver_openaq_initial.py` và các tệp cập nhật gia tăng tương ứng |
| Gold | `gold_air_quality_hourly_initial.py`, `gold_air_quality_hourly_incremental.py`, `gold_air_quality_daily.py`, `gold_air_quality_daily_incremental.py` |
| Dự báo | `pm25_full_day.py`, `gold_pm25_training.py`, `forecast_pm25.py`, `train_pm25_xgboost.py`, `pm25_open_meteo_forecast.py` |
| Đánh giá và xuất dữ liệu | `evaluate_pm25_forecast.py`, `export_powerbi_csv.py` |

Các module chứa hàm dùng chung, chẳng hạn `pm25_open_meteo_forecast.py`, vẫn cần thiết cho quy trình trọn ngày dù không còn chạy phương án dự báo 10 giờ trước đây.

## 8. Hướng dẫn triển khai

### Bước 1. Chuẩn bị môi trường

- Docker Desktop hoặc Docker Engine có Docker Compose v2.
- CPU, RAM và dung lượng ổ đĩa đủ để chạy các dịch vụ và huấn luyện mô hình.
- API key OpenWeatherMap và OpenAQ có quyền truy cập các điểm cuối cần dùng.
- Power BI Desktop (nếu cần mở báo cáo).

Tạo tệp `.env` tại thư mục gốc dự án theo các biến trong `docker-compose.yml`:

| Nhóm | Biến cấu hình |
| --- | --- |
| Phiên bản | `SPARK_VERSION=4.0.1`, `DELTA_VERSION=4.0.1`, `HADOOP_AWS_VERSION=3.4.1`, `AIRFLOW_VERSION=3.3.1`, `POSTGRES_VERSION=17.11` |
| MinIO | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_BUCKET=air-quality` |
| PostgreSQL | `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` |
| Airflow | `AIRFLOW_ADMIN_USERNAME`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_EMAIL`, `AIRFLOW_ADMIN_FIRSTNAME`, `AIRFLOW_ADMIN_LASTNAME`, `AIRFLOW_UID` |
| Nguồn dữ liệu | `OPENWEATHER_API_KEY`, `OPENAQ_API_KEY` |
| Múi giờ | `TZ=Asia/Ho_Chi_Minh` |

Sử dụng thông tin xác thực của riêng bạn. Kiểm tra cấu hình S3A trong Spark tương ứng với thông tin MinIO. Các thư mục script, dữ liệu và mô hình phải được mount đúng cho Jupyter và Airflow; pipeline dự báo sử dụng đường dẫn `/home/jovyan/work`.

### Bước 2. Khởi động các dịch vụ

Chạy các lệnh sau tại thư mục gốc:

```powershell
docker compose config --quiet
docker compose build
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Sau khi khởi động, kiểm tra bucket `air-quality` và trạng thái các container.

| Dịch vụ | Địa chỉ |
| --- | --- |
| Apache Airflow | http://localhost:8080 |
| JupyterLab | http://localhost:8888 |
| MinIO Console | http://localhost:9001 |
| MinIO S3 API | http://localhost:9000 |
| Spark Master UI | http://localhost:8081 |
| Spark Worker UI | http://localhost:8082 |
| Spark SQL Thrift Server | `localhost:10000` |

Các container kết nối với nhau qua tên dịch vụ trong mạng Docker, ví dụ `minio:9000` và `spark-master:7077`, thay vì sử dụng `localhost`.

### Bước 3. Khởi tạo dữ liệu

Nếu bucket chưa có dữ liệu, chạy các chương trình initial theo thứ tự:

1. Bronze cho ba nguồn OpenWeatherMap, Open-Meteo và OpenAQ.
2. Silver cho từng nguồn.
3. `gold_air_quality_hourly_initial.py`.
4. `gold_air_quality_daily.py`.

Kiểm tra lược đồ, số dòng, độ đầy đủ và khoảng thời gian của các bảng trước khi bật quy trình cập nhật gia tăng. Nạp dữ liệu lịch sử có thể mất nhiều thời gian tùy phạm vi và tình trạng API.

### Bước 4. Chuẩn bị mô hình dự báo

Nếu đã có đủ ba mô hình trong `models/pm25_full_day/`, có thể sử dụng các mô hình đã huấn luyện. Nếu chưa có, tải bản tin khí tượng cần thiết và huấn luyện lại sau khi đã chuẩn bị dữ liệu Gold.

Ví dụ chạy trong container Jupyter:

```powershell
docker compose exec jupyter bash
```

```bash
cd /home/jovyan/work/scripts

python pm25_full_day.py --help

python pm25_full_day.py fetch --from-date YYYY-MM-DD --to-date YYYY-MM-DD

python pm25_full_day.py train \
  --forecast-train-from YYYY-MM-DD \
  --validation-from YYYY-MM-DD \
  --test-from YYYY-MM-DD \
  --test-through YYYY-MM-DD
```

Thay các mốc `YYYY-MM-DD` bằng ngày thực tế có đủ dữ liệu. Mốc chia tập phải theo thứ tự thời gian; ngày bắt đầu tập kiểm tra không được sau ngày kết thúc tập kiểm tra. Cần có lịch sử Gold và cache khí tượng tương ứng.

### Bước 5. Chạy pipeline

Mở Airflow, kiểm tra connection `spark_default` đến Spark Master, sau đó bật DAG cập nhật Lakehouse và DAG `pm25_full_day_daily`.

Có thể kiểm thử dự báo thủ công trong Jupyter:

```bash
python pm25_full_day.py predict --date YYYY-MM-DD --dry-run
python pm25_full_day.py evaluate --date YYYY-MM-DD
python pm25_full_day.py export --date YYYY-MM-DD
python export_powerbi_csv.py history
```

`--dry-run` không ghi dự báo vào bảng Delta. Các bước đánh giá và xuất dự báo yêu cầu đã có kết quả lưu trong Gold cho ngày tương ứng. Khi chạy thật, sử dụng ngày hiện tại theo giờ Việt Nam và bảo đảm dữ liệu đầu vào đã cập nhật.

## 9. Báo cáo Power BI

Dữ liệu phục vụ báo cáo được xuất vào thư mục `data/`.

| Tệp hoặc thư mục | Nội dung |
| --- | --- |
| `air_quality_daily.csv` | PM2.5 trung bình và độ đầy đủ theo ngày |
| `air_quality_hourly.csv` | PM2.5 và khí tượng theo giờ, mặc định 30 ngày gần nhất có dữ liệu |
| `pm25_full_day_forecasts.csv` | Kết quả dự báo trọn ngày của ba phương án |
| `pm25_full_day_evaluation/` | Kết quả đánh giá dự báo theo ngày và phương án |
| `openaq_full_day_evaluation/` | Kết quả đối chiếu OpenAQ do notebook xuất riêng (tùy chọn) |

Báo cáo Power BI gồm năm trang: tổng quan PM2.5, dữ liệu theo giờ và khí tượng, dự báo PM2.5, đánh giá dự báo và đối chiếu với OpenAQ.

Nếu sử dụng tệp `Air Quality.pbix`, cập nhật đường dẫn nguồn dữ liệu trên máy rồi làm mới báo cáo. Việc cập nhật Gold hoặc xuất CSV không đồng nghĩa với việc Power BI đã tự động làm mới.

## 10. Vận hành và hướng phát triển

Kiểm tra trạng thái và nhật ký:

```powershell
docker compose ps
docker compose logs -f spark-master
docker compose logs -f spark-thrift
```

Dừng các dịch vụ:

```powershell
docker compose down
```

Không sử dụng `docker compose down -v` nếu muốn giữ dữ liệu MinIO và PostgreSQL/Airflow.

### Hạn chế và hướng phát triển

- API bên ngoài có thể bị gián đoạn hoặc trả HTTP 504; tăng cường giám sát độ trễ, độ phủ và tách luồng nạp bù khỏi cập nhật thường xuyên.
- Phạm vi số đo OpenAQ còn hạn chế; mở rộng dữ liệu đối chứng và nghiên cứu hiệu chỉnh sai lệch.
- Một số giờ đích đã qua khi tạo dự báo; điều chỉnh lịch chạy và đánh giá riêng các giờ thực sự được dự báo trước.
- Huấn luyện XGBoost đưa dữ liệu sang pandas trên driver; cần tối ưu bộ nhớ khi mở rộng dữ liệu.
- Bổ sung kiểm tra độ đầy đủ trước khi xuất và tự động làm mới báo cáo Power BI.

