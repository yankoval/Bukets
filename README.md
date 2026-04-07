# Yandex Cloud S3 Presigned URLs

Утилита для работы с подписанными URL в Yandex Cloud Object Storage. Поддерживает методы PUT (единая ссылка) и POST (HTML-формы).

## Установка

```bash
pip install -r requirements.txt
```

## Настройка

Установите переменные окружения:
```bash
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
```

## Использование

### Генерация PUT-ссылки (по умолчанию)

Выводит только саму ссылку, которую можно использовать в PUT-запросе.

```bash
python s3_presigned_urls_yandex.py --action generate --bucket my-bucket --key test.txt
```

Пример использования с `curl`:
```bash
# Если ссылка была создана без указания Content-Type
curl -X PUT -T local_file.txt "https://storage.yandexcloud.net/..."

# Если ссылка была создана с --content-type image/jpeg
curl -X PUT -H "Content-Type: image/jpeg" -T photo.jpg "https://storage.yandexcloud.net/..."
```

### Генерация POST-формы

Выводит подробную информацию, включая поля формы и пример HTML.

```bash
python s3_presigned_urls_yandex.py --action generate --method post --bucket my-bucket --key test.txt
```

Пример HTML формы:
```html
<form action="https://storage.yandexcloud.net/my-bucket" method="post" enctype="multipart/form-data">
  <input type="hidden" name="key" value="test.txt">
  <input type="hidden" name="bucket" value="my-bucket">
  <input type="hidden" name="X-Amz-Algorithm" value="AWS4-HMAC-SHA256">
  <!-- остальные поля, сгенерированные скриптом -->
  <input type="file" name="file" required>
  <button type="submit">Загрузить файл</button>
</form>
```

Пример с `curl` для POST:
```bash
curl -X POST \
  -F "key=test.txt" \
  -F "bucket=my-bucket" \
  -F "X-Amz-Algorithm=AWS4-HMAC-SHA256" \
  ... \
  -F "file=@local_file.txt" \
  https://storage.yandexcloud.net/my-bucket
```

### Загрузка файла через CLI

```bash
# PUT (по умолчанию)
python s3_presigned_urls_yandex.py --action upload --bucket my-bucket --key test.txt --file local.txt

# POST
python s3_presigned_urls_yandex.py --action upload --method post --bucket my-bucket --key test.txt --file local.txt
```

### Скачивание файла

```bash
python s3_presigned_urls_yandex.py --action download --bucket my-bucket --key test.txt --output downloaded.txt
```
