# DEPI Data Engineering Project — Books Ingestion + ETL

## الملفات الموجودة

| الملف | الوظيفة |
|---|---|
| `ingestion_pipeline_updated.py` | كود Python المتكامل: Ingestion + Cleaning + Transformations + Joins + Validation + Export |
| `books_data_with_sales.csv` | الداتا الأصلية كما وصلت — **لم يتم تعديلها** |
| `etl_output/ingested_books_raw.csv` | نسخة من الداتا بعد ingestion وقبل التنظيف |
| `etl_output/books_sales_cleaned.csv` | الداتا المنظفة والمنسقة، مع IDs وحقول التاريخ |
| `etl_output/dim_books.csv` | جدول بيانات الكتب (Dimension) — كتاب واحد لكل `book_id` |
| `etl_output/dim_dates.csv` | جدول تواريخ المبيعات (Dimension) — تاريخ واحد لكل `date_id` |
| `etl_output/fact_sales.csv` | جدول معاملات البيع (Fact) مع foreign keys |
| `etl_output/books_sales_enriched.csv` | البيانات بعد عمل **Pandas merge/joins** بين Fact وDimensions |
| `etl_output/rejected_rows.csv` | أي سجلات غير صالحة، مع سبب الرفض؛ فاضي في الداتا الحالية |
| `etl_output/etl_quality_report.json` | تقرير آلي لأعداد السجلات والمفقود والمكرر والتصحيحات والـ joins |

## تشغيل المشروع

1. فك الضغط، وافتح Terminal أو VS Code داخل فولدر `DEPI_Books_ETL_Project`.
2. تثبيت المكتبات (مرة واحدة):

   ```bash
   pip install -r requirements.txt
   ```

3. تشغيل كامل الـ pipeline:

   ```bash
   python ingestion_pipeline_updated.py
   ```

4. هتلاقي كل النتائج في فولدر `etl_output`، والتشغيل الجديد بيحدث النتائج من المصدر.

لو هتستخدم ملف مختلف:

```bash
python ingestion_pipeline_updated.py --input "C:/path/books.csv"
```

## شرح خطوات ETL المطلوبة

### 1) Handle missing values and duplicates
- يستخدم `isna()` لاكتشاف القيم الناقصة، مع اعتبار الخانات الفارغة أو `N/A` أو `null` ناقصة.
- يضع `Unknown` في نوع الكتاب أو حالة المخزون عند غيابها، ويترك التقييم غير المعروف كقيمة nullable بدل اختراع تقييم.
- يسترجع `unit_cost` من `total_cost / quantity_sold` فقط إذا كانت القيم موثوقة ومتاحة.
- لا يخترع اسم كتاب أو تاريخ بيع أو سعر أو كمية. السجل الناقص في المعلومات الأساسية يتسجل في `rejected_rows.csv` مع السبب.
- يحذف التكرارات لنفس **سجل البيع الكامل** (بعد توحيد حقوله الأساسية)، وليس كل عنوان كتاب مكرر؛ من الممكن بيع نفس الكتاب مرتين.

### 2) Standardize data types and formats
- `book_price`: تحويل السعر مثل `£51.77` إلى الرقم `51.77`، مع توضيح العملة `GBP`.
- `sales_date`: تحويل التواريخ إلى النوع `datetime` ثم إخراجها بصيغة `YYYY-MM-DD`.
- `quantity_sold`: عدد صحيح (`int64`).
- `unit_cost`, `total_sales`, `total_cost`, `profit`, `profit_margin_pct`: أرقام قابلة للحساب؛ القيم المحسوبة تتم مراجعتها وإعادة حسابها من سعر/كمية/تكلفة الوحدة.
- `rating`: تحويل `One` إلى `1` وهكذا حتى `Five` إلى `5`.
- تنظيف المسافات وتوحيد حالة المخزون.

### 3) Perform joins and transformations with Pandas
- إنشاء `book_id` و`date_id` وربط المعاملات بجدولي `dim_books` و`dim_dates` باستخدام `pandas.merge()`.
- استخدام `validate="many_to_one"` والتأكد من عدم ضياع أي صف.
- إنشاء حقول: `sales_year`, `sales_month`, `year_month`, بالإضافة إلى `quarter`, `month_name`, `day_of_week` في جدول التواريخ.
- إنشاء وحساب `total_sales = book_price * quantity_sold`, و`total_cost = unit_cost * quantity_sold`, و`profit = total_sales - total_cost`, و`profit_margin_pct`.
- الاحتفاظ بسعر البيع على مستوى المعاملة وليس في جدول الكتب، لأن نفس الكتاب قد يظهر بأكثر من سعر في تاريخين مختلفين.
- **مهم:** `sale_id` معرّف مُولّد داخل المشروع، وليس معرف المعاملة الأصلي، لأن المصدر لا يحتوي على transaction ID.

## نتائج تشغيل البيانات المرفقة

| المؤشر | النتيجة |
|---|---:|
| عدد الصفوف الأصلية | 500 |
| عدد الأعمدة الأصلية | 12 |
| عدد القيم الناقصة الأصلية | 0 |
| عدد المعاملات المكررة المحذوفة | 0 |
| عدد الصفوف المستبعدة | 0 |
| عدد الصفوف بعد التنظيف | 500 |
| عدد الكتب المختلفة | 499 |
| عدد التواريخ المختلفة | 356 |
| عدد الصفوف بعد الـ joins | 500 |
| إجمالي الكمية المباعة | 5,309 |
| إجمالي المبيعات | £186,763.95 |
| إجمالي التكلفة | £124,685.36 |
| إجمالي الربح | £62,078.59 |

**ملاحظة:** جرى اختبار المنطق أيضًا على عينة اصطناعية بها قيم ناقصة ومكررات وتواريخ غير صالحة: النظام استرجع تكاليف معروفة، وحذف تكرارًا فعليًا، ورفض الصفوف غير القابلة للاعتماد دون إيقاف المعالجة.

## شرح مختصر للعرض في البروجكت

> Started by validating the incoming books sales file and inspecting its data quality. Then I used Pandas to handle nulls and duplicates, standardized currencies, ratings, numeric values, and dates, and recalculated sales/profit metrics. Finally, I created book and date dimension tables and a sales fact table, then joined them with validated many-to-one Pandas merges. All data-quality findings and outputs are exported automatically.
