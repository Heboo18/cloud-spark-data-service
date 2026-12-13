# دليل تشغيل المشروع على Databricks خطوة بخطوة

كل الخطوات من المتصفح، بدون تثبيت أي برنامج. الأسماء المكتوبة بالإنجليزي هي أسماء الأزرار كما تظهر في Databricks.

---

## الخطوة 1: جلب الكود من GitHub إلى Databricks (مرة واحدة)

1. من القائمة اليسرى اضغطي **Workspace**.
2. افتحي مجلدك الشخصي (**Home**، باسم إيميلك).
3. اضغطي **Create** (أعلى اليمين)، ثم **Git folder**.
4. في **Git repository URL** الصقي:
   `https://github.com/Heboo18/cloud-spark-data-service.git`
5. اضغطي **Create Git folder**. سيظهر مجلد اسمه `cloud-spark-data-service` فيه المجلدات `app` و`jobs` و`setup`.

> عندما أعدّل الكود لاحقاً على GitHub: افتحي المجلد، واضغطي اسم الفرع (**main**) في الأعلى، ثم **Pull**.

---

## الخطوة 2: تشغيل ملف الإعداد (مرة واحدة)

1. افتحي `cloud-spark-data-service` ثم `setup` ثم `setup_notebook`.
2. في الأعلى تأكدي أن الحوسبة **Serverless** (زر Connect).
3. اضغطي **Run all**.
4. في الخلية الأخيرة قد تظهر رسالة `App not found yet`. هذا طبيعي، لأن التطبيق لم يُنشأ بعد.

النتيجة:
- مخزن سحابي اسمه `spark_service` (تجدينه في **Catalog** ثم `workspace` ثم `default` ثم **Volumes**).
- مهمة Spark اسمها `spark-data-service-runner` (تجدينها في **Jobs & Pipelines**).

📸 صوّري نتيجة الخلايا وابعتيها لي إذا ظهر خطأ باللون الأحمر.

---

## الخطوة 3: إنشاء التطبيق (Databricks App)

1. من القائمة اليسرى اضغطي **Compute**، ثم تبويب **Apps**، ثم **Create app**.
2. اختاري **Create a custom app**.
3. **App name**: اكتبي `spark-data-service` بالضبط، ثم **Next: Configure**.
4. في قسم **App resources** اضغطي **+ Add resource**، وأضيفي اثنين:

   | النوع | ماذا تختارين | Permission | Resource key |
   |---|---|---|---|
   | **Job** | `spark-data-service-runner` | **Can manage run** | `runner-job` |
   | **UC volume** | `workspace.default.spark_service` | **Can read and write** | `volume` |

   انتبهي أن تكتبي **Resource key** كما هو في الجدول بالضبط.
5. اضغطي **Create app**، وانتظري حتى تصبح حالة الحوسبة (**App status**) **Running**. يأخذ ذلك حوالي دقيقتين.

---

## الخطوة 4: نشر الكود على التطبيق

1. في صفحة التطبيق اضغطي **Deploy**.
2. اختاري المجلد: `Users` ثم (إيميلك) ثم `cloud-spark-data-service` ثم **`app`**، واضغطي **Select**، ثم **Deploy**.
3. انتظري 2–4 دقائق حتى يظهر **Deployment status: Succeeded**.
4. افتحي الرابط الظاهر أعلى صفحة التطبيق (ينتهي بـ `databricksapps.com`). هذا **رابط التطبيق** الذي يوضع في التقرير.

بعدها ارجعي إلى `setup_notebook` وشغّلي **الخلية الأخيرة فقط** مرة ثانية، لتأكيد الصلاحيات.

> عند أي تحديث للكود: اعملي **Pull** للـ Git folder (الخطوة 1)، ثم **Deploy** مرة ثانية من المجلد نفسه.

📸 إذا ظهر خطأ في النشر: من صفحة التطبيق افتحي تبويب **Logs**، وصوّريه لي.

---

## الخطوة 5: تجهيز مجموعتي البيانات

نزّليهما على جهازك من موقع UCI:
- **Covertype**: https://archive.ics.uci.edu/dataset/31/covertype ← زر **DOWNLOAD** (ملف zip حجمه حوالي 11 MB).
- **Online Retail II**: https://archive.ics.uci.edu/dataset/502/online+retail+ii ← زر **DOWNLOAD** (حوالي 44 MB).

ثم ارفعيهما من صفحة **Datasets** في التطبيق، **كما هما بدون فك الضغط**. التطبيق يحوّلهما تلقائياً:
- Covertype: ملف داخل ملف مضغوط، ويضيف التطبيق أسماء الأعمدة.
- Online Retail: ملف Excel. تحويله يأخذ بضع دقائق، فانتظري ولا تغلقي الصفحة.

> إذا فشل رفع ملف كبير: ارفعيه داخل Databricks في **Catalog** ← `workspace` ← `default` ← Volumes ← `spark_service` ← مجلد `incoming` (زر **Upload to this volume**)، ثم من صفحة Datasets في التطبيق استخدمي **Import a large file from the volume**.

---

## الخطوة 6: الاستخدام (وهذا ما تعرضينه في الفيديو)

1. **Datasets**: افتحي مجموعة البيانات، ثم **Run inspection**. تظهر الإحصاءات والقيم المفقودة والارتباطات.
2. تبويب **Preparation**: اختاري مثلاً *Remove rows with missing values* و*Remove duplicate rows*. تظهر مجموعة بيانات جديدة اسمها `(prepared)`.
3. **Run analysis**: اختاري البيانات، والمهمة، وعدد العُمّال (Parallel workers)، ثم **Submit job**.

| المهمة | البيانات | الإعدادات |
|---|---|---|
| Classification | Covertype | Label = `Cover_Type`، والخصائص select all، والخوارزمية Random Forest |
| Clustering | Covertype | أول 10 أعمدة (من Elevation إلى Horizontal_Distance_To_Fire_Points)، وk = 4، مع تفعيل compare k |
| FP-Growth | Online Retail II | Transaction = `Invoice`، وItem = `Description`، وmin support = `0.02` |
| Time aggregation | Online Retail II | Date = `InvoiceDate`، وValue = `Quantity` × `Price`، وGroup = `Country`، وMonth |

4. **Jobs**: تابعي الحالة (Queued ثم Running ثم Completed أو Failed). في صفحة كل مهمة رابط **Databricks run** يفتح تفاصيل التنفيذ في Databricks.
5. **قياس الأداء**: افتحي مهمة مكتملة، ثم **Run benchmark with these parameters** (أحجام 1 و2 و4 و8، و3 تكرارات). يكفي عمل ذلك لمهمتين، وأقترح Classification وClustering.
6. **Performance**: هنا جدول التسريع والكفاءة والرسوم البيانية، وزر **Export CSV**.

> النسخة المجانية لها حصة استخدام يومية. لو توقفت المهام برسالة عن الحصة (quota)، فأكملي في اليوم التالي، والبيانات لا تضيع.

---

## الخطوة 7: إعطاء الدكتور إمكانية الدخول (للتسليم)

رابط التطبيق يحتاج تسجيل دخول إلى Databricks. لذلك، قبل التسليم:
- في صفحة التطبيق اضغطي **Permissions**، وأضيفي إيميل الدكتور (أو أي مستخدم)، وامنحيه **Can use**، إن كانت الإضافة متاحة في النسخة المجانية.
- أو اكتبي في التقرير بيانات دخول، كما يسمح القالب: *"with any username and password if needed"*.

---

## لقطات الشاشة المطلوبة للتقرير

1. الصفحة الرئيسية للتطبيق.
2. صفحة رفع البيانات، ونتيجة **Inspection**.
3. نتيجة **Preparation**.
4. نتيجة كل واحدة من المهام الأربع.
5. صفحة **Jobs** وفيها حالات مختلفة.
6. صفحة **Performance**: الجدول والرسوم.
7. من Databricks: **Jobs & Pipelines** ← `spark-data-service-runner` ← قائمة الـ runs، وصفحة run أثناء التشغيل.
8. من Databricks: الـ Volume `spark_service` وفيه المجلدات.
9. صفحة **Platform** في التطبيق.
