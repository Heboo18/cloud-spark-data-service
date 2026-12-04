# دليل تشغيل المشروع على Azure خطوة بخطوة

هذا الدليل لمن يستخدم منصة سحابية لأول مرة. اتّبعي الخطوات بالترتيب، وانسخي الأوامر كما هي.

---

## الخطوة 1: فتح حساب Azure for Students (مرة واحدة)

1. ادخلي إلى: https://azure.microsoft.com/free/students
2. اضغطي **Start free** وسجّلي بإيميل الجامعة (`...@iugaza.edu.ps` أو `...@students.iugaza.edu.ps`).
3. أكملي التحقق من الإيميل ورقم الهاتف. لا تحتاجين بطاقة ائتمان.
4. بعد التفعيل افتحي بوابة Azure: https://portal.azure.com

> إذا رفض الموقع إيميل الجامعة، جرّبي "Verify academic status" بإرسال وثيقة تثبت أنك طالبة، أو اسألي قسم الحاسوب في الجامعة.

---

## الخطوة 2: إنشاء مخزن سحابي (Storage Account)

هنا تُحفظ البيانات المرفوعة والنتائج بشكل دائم.

1. في البوابة اكتبي في البحث بالأعلى **Storage accounts**، ثم اضغطي **+ Create**.
2. **Resource group**: اضغطي *Create new* واكتبي `spark-project-rg`.
3. **Storage account name**: اسم بحروف صغيرة وأرقام فقط، مثل `iugsparkdata2027`.
4. **Region**: اختاري المنطقة نفسها التي ستستخدمينها للجهاز الافتراضي، مثل *West Europe* أو *North Europe*.
5. **Redundancy**: اختاري **LRS** لأنه الأرخص.
6. اضغطي **Review + create** ثم **Create**.
7. بعد الإنشاء افتحي الـ Storage account، ثم من القائمة اليسرى **Security + networking → Access keys**.
8. اضغطي **Show** بجانب **Connection string** تحت *key1* وانسخيها. ستحتاجينها في الخطوة 6.

---

## الخطوة 3: إنشاء الجهاز الافتراضي (Virtual Machine)

1. ابحثي عن **Virtual machines**، ثم اضغطي **+ Create → Azure virtual machine**.
2. في تبويب **Basics**:
   - **Resource group**: `spark-project-rg`
   - **Virtual machine name**: `spark-vm`
   - **Region**: المنطقة نفسها التي اخترتها في الخطوة 2.
   - **Image**: **Ubuntu Server 24.04 LTS - x64**
   - **Size**: اضغطي *See all sizes* واختاري جهازاً فيه **4 vCPUs و16 GiB** على الأقل، مثل `Standard_D4s_v5` أو `Standard_B4ms`. إذا سمحت حصتك (quota) بـ **8 vCPUs**، مثل `Standard_D8s_v5`، فهو أفضل لتجارب الأداء على 8 عُمّال.
   - **Authentication type**: اختاري **Password**، واكتبي اسم مستخدم مثل `azureuser` وكلمة مرور قوية واحفظيها.
   - **Public inbound ports**: اختاري *Allow selected ports* ثم **HTTP (80)** و**SSH (22)**.
3. في تبويب **Disks**: اختاري **Standard SSD** بحجم 64 GB.
4. اضغطي **Review + create** ثم **Create**، وانتظري دقيقتين تقريباً.

> إذا ظهرت رسالة أن الحجم غير متاح أو أن الحصة غير كافية، جرّبي حجماً آخر بـ 4 vCPUs، أو منطقة أخرى.
> يمكنك مراجعة الحصة من **Subscriptions → (اشتراكك) → Usage + quotas**.

### إعطاء الجهاز اسماً ثابتاً (حتى لا يتغير رابط التطبيق)

1. افتحي الجهاز `spark-vm`. في صفحة **Overview** اضغطي على رابط **Public IP address**.
2. من **Configuration**:
   - **Assignment**: اختاري **Static**.
   - **DNS name label**: اكتبي اسماً مثل `iug-spark-service`.
3. اضغطي **Save**. سيصبح رابط تطبيقك مثل:
   `http://iug-spark-service.westeurope.cloudapp.azure.com`
   وهذا هو الرابط الذي تضعينه في التقرير.

---

## الخطوة 4: الدخول إلى الجهاز

**على Windows:** افتحي **PowerShell** واكتبي (ضعي عنوان IP جهازك من صفحة Overview):

```bash
ssh azureuser@<IP-ADDRESS>
```

اكتبي `yes` عند السؤال، ثم كلمة المرور. لن تظهر الحروف أثناء الكتابة، وهذا طبيعي.

> بديل بدون برامج: من صفحة الجهاز في البوابة اضغطي **Connect → SSH using Azure CLI** أو **Serial console**.

---

## الخطوة 5: تنزيل المشروع وتثبيت Docker

انسخي هذه الأوامر داخل نافذة الجهاز (ضعي رابط مستودعك على GitHub):

```bash
git clone https://github.com/<USERNAME>/<REPO>.git spark-service
cd spark-service
bash scripts/setup_vm.sh
exit
```

ثم ادخلي مرة ثانية بأمر `ssh` نفسه. هذا ضروري حتى تعمل صلاحيات Docker.

---

## الخطوة 6: إعداد الاتصال بالمخزن السحابي

```bash
cd spark-service
cp .env.example .env
nano .env
```

في السطر `AZURE_STORAGE_CONNECTION_STRING=` الصقي الـ Connection string من الخطوة 2 بعد علامة `=` مباشرة بدون مسافات.
للحفظ: اضغطي `Ctrl+O` ثم `Enter`، وللخروج اضغطي `Ctrl+X`.

---

## الخطوة 7: تشغيل الخدمة

```bash
docker compose up -d --build
```

أول مرة يأخذ البناء من 5 إلى 10 دقائق. بعدها تأكدي أن كل شيء يعمل:

```bash
docker compose ps
```

يجب أن ترَي `spark-master` و8 نسخ من `spark-worker` و`web`، وكلها بحالة **running**.

افتحي في المتصفح: `http://<DNS-NAME-أو-IP>`
وفي صفحة **Cluster** يجب أن يظهر **8 workers**.

---

## الخطوة 8: تحميل مجموعتي البيانات

```bash
docker compose exec web python /scripts/fetch_datasets.py
```

يحمّل هذا الأمر من UCI:

- **Covertype**: 581 ألف صف، و54 خاصية، و7 أصناف. نستخدمها للتصنيف وK-Means.
- **Online Retail II**: حوالي مليون سطر فواتير. نستخدمها لـ FP-Growth والتجميع الزمني.

يحتاج من 3 إلى 5 دقائق. ولتجربة صفحة الرفع في الفيديو، يمكنك رفع أي ملف CSV صغير من جهازك.

---

## الخطوة 9: الاستخدام (وهذا ما تعرضينه في الفيديو)

1. **Datasets**: افتحي مجموعة بيانات، ثم اضغطي **Run inspection** لتظهر الإحصاءات.
2. تبويب **Preparation**: اختاري مثلاً *Fill numbers with the median* و*Remove duplicate rows*. ستظهر مجموعة بيانات جديدة اسمها `(prepared)`.
3. **Run analysis**: اختاري البيانات والمهمة وعدد العُمّال، ثم **Submit**.

إعدادات مقترحة لكل مهمة:

| المهمة | البيانات | الإعدادات |
|---|---|---|
| Classification | Covertype | Label = `Cover_Type`، والخصائص = كل الأعمدة (select all)، والخوارزمية Random Forest |
| Clustering | Covertype | أول 10 أعمدة رقمية (Elevation حتى Horizontal_Distance_To_Fire_Points)، وk = 4، مع تفعيل *compare k* |
| FP-Growth | Online Retail II | Transaction = `Invoice`، وItem = `Description`، وmin support = `0.02` |
| Time aggregation | Online Retail II | Date = `InvoiceDate`، وValue = `Quantity` × `Price`، وGroup = `Country`، وMonth |

4. **Jobs**: تابعي حالة المهام (Scheduled، ثم Running، ثم Completed أو Failed).
5. افتحي أي مهمة مكتملة، ثم اضغطي **Run benchmark** في أسفل الصفحة. تُشغَّل المهمة 3 مرات على كل من 1 و2 و4 و8 عُمّال.
6. **Performance**: هنا الجدول والمنحنيات الجاهزة للتقرير. اضغطي **Export CSV** لتحميل الأرقام.

> **ملاحظة مهمة للتقرير:** إذا كان جهازك فيه 4 vCPUs فقط، فالعُمّال الثمانية يتقاسمون 4 أنوية. لذلك سيتوقف التسريع تقريباً بعد 4 عُمّال.
> هذه نتيجة صحيحة وتُناقَش في التقرير (oversubscription و cluster overhead). إذا كانت المهمة سريعة جداً (أقل من 20 ثانية)، فاستخدمي خيار **Replicate rows × 3** لتكبير البيانات.

---

## الخطوة 10: توفير الرصيد

- عندما لا تستخدمين الجهاز، افتحيه في البوابة واضغطي **Stop**، ثم تأكدي أن حالته صارت **Stopped (deallocated)**.
- قبل التصوير أو تسليم الرابط للدكتور، اضغطي **Start**، ثم انتظري دقيقة. الخدمة تعمل تلقائياً عند التشغيل.
- يجب أن يكون الجهاز **شغّالاً** في الفترة التي سيفتح فيها الدكتور الرابط.

---

## أوامر مفيدة عند حدوث مشكلة

```bash
docker compose ps                    # حالة الحاويات
docker compose logs -f web           # سجل التطبيق (Ctrl+C للخروج)
docker compose logs spark-master     # سجل الـ master
docker compose restart               # إعادة تشغيل كل شيء
git pull && docker compose up -d --build   # تحديث الكود بعد تعديله على GitHub
free -h                              # الذاكرة المتاحة
```

**إذا كانت ذاكرة الجهاز 8 GB فقط:** عدّلي في ملف `.env` القيمتين:
`SPARK_EXECUTOR_MEMORY=512m` و`SPARK_DRIVER_MEMORY=1g`، ثم شغّلي:

```bash
WORKER_MEMORY=768m docker compose up -d
```

**إذا فشل بناء الصورة بسبب `spark:3.5.3...`:** غيّري السطر الثاني في `Dockerfile` إلى:
`ARG SPARK_IMAGE=apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`
