# تشغيل المشروع على GitHub Codespaces (مجاني، بدون بطاقة)

## 1) إنشاء الـ Codespace (مرة واحدة)

1. افتحي صفحة المستودع على GitHub.
2. اضغطي الزر الأخضر **Code**، ثم اختاري تبويب **Codespaces**.
3. اضغطي **...** (النقاط الثلاث) ثم **New with options**.
4. **Machine type**: اختاري أكبر جهاز متاح لك، **8-core** إن ظهر وإلا **4-core**. لا تختاري 2-core، فذاكرته لا تكفي.
5. اضغطي **Create codespace**، وانتظري 2–3 دقائق حتى تفتح صفحة تشبه VS Code داخل المتصفح.

## 2) تشغيل الخدمة

في نافذة **Terminal** أسفل الصفحة (إن لم تظهر اضغطي `` Ctrl+` ``) انسخي:

```bash
docker compose up -d --build
```

أول مرة يأخذ 5–10 دقائق. بعدها:

```bash
docker compose ps
```

يجب أن ترَي `spark-master` و8 نسخ `spark-worker` و`web`، كلها **running** أو **Up**.

## 3) فتح التطبيق

1. اضغطي تبويب **PORTS** بجانب Terminal.
2. على المنفذ **8000** اضغطي أيقونة الكرة الأرضية 🌐 (Open in Browser).
3. ليتمكن غيرك (الدكتور) من فتح الرابط: زر يمين على 8000 ← **Port Visibility** ← **Public**.

## 4) تحميل مجموعتي البيانات

```bash
docker compose exec web python /scripts/fetch_datasets.py
```

(3–5 دقائق، يحمّل Covertype وOnline Retail II من UCI)

بعدها اتبعي **الخطوة 9** في ملف `DEPLOY_AR.md` (الاستخدام، المهام الأربع، وقياس الأداء).

## 5) توفير الحصة المجانية

- الحساب المجاني فيه 120 ساعة-نواة شهرياً: جهاز 4-core ≈ 30 ساعة، و8-core ≈ 15 ساعة.
- عند الانتهاء: من https://github.com/codespaces اضغطي **...** بجانب الـ Codespace ← **Stop codespace**.
- **لا تضغطي Delete**، وإلا تُحذف البيانات والنتائج.
- للرجوع: افتحي الصفحة نفسها واضغطي على اسم الـ Codespace، ثم شغّلي `docker compose up -d` مرة ثانية.

## إذا ظهرت مشكلة

```bash
docker compose logs -f web      # سجل التطبيق (Ctrl+C للخروج)
docker compose restart          # إعادة تشغيل كل شيء
free -h                         # الذاكرة المتاحة
```

إذا كانت الذاكرة أقل من 16 GB، اكتبي في الـ Terminal:

```bash
echo "SPARK_EXECUTOR_MEMORY=512m" >> .env && echo "SPARK_DRIVER_MEMORY=1g" >> .env
WORKER_MEMORY=768m docker compose up -d
```
