# Veri şeması ve örnek (sentetik) kayıtlar

> **Not:** Bu depoda gerçek işlem verisi bulunmamaktadır. Tez çalışmasında kullanılan
> 10.822 kayıtlık gerçek veri seti, kaynak kurumla yapılan izin kapsamında paylaşılamamaktadır.
> Aşağıdaki şema, betiklerin beklediği alan adlarını ve türlerini belgelemek; örnek kayıtlar ise
> betikleri kendi verinizle veya tamamen uydurma verilerle deneyebilmeniz için verilmiştir.
> **Örnek kayıtlar gerçek kayıtlardan türetilmemiştir, tamamen kurgusaldır.**

## Şema

`payment_service.py` ve `scripts/load_test_replay.py`, aşağıdaki alanlara sahip JSON kayıt dizisi (bir işlem = bir obje) bekler:

| Alan | Tür | Açıklama |
|---|---|---|
| `transaction_id` | string | İşlemin benzersiz kimliği |
| `user_id` | integer | **Üretilmiş alan.** Satır sırasına göre 500 değer arasında döner; gerçek müşteriyi göstermez |
| `amount` | float | İşlem tutarı, `currency` alanındaki para biriminde |
| `currency` | string | `"TL"`, `"USD"`, `"EUR"`, `"GBP"` değerlerinden biri |
| `is_3d_secure` | boolean | 3-D Secure doğrulaması uygulandı mı |
| `is_approved` | boolean | İşlem onaylandı mı |
| `err_msg` | string \| null | Reddedilen işlemler için hata mesajı, onaylı işlemlerde `null` |
| `is_tc40_cb` | boolean | Hedef etiket: işlem daha sonra TC40/chargeback ile dolandırıcılık olarak işaretlendi mi |
| `bank` | string | **Üretilmiş alan.** Bankayı temsil eden anahtar kelime (örn. `"banka_a"`) |
| `basket_item_count` | integer | **Üretilmiş alan.** Sepetteki ürün sayısı |

Kaynak kurumdan gelen dosyada yalnızca yedi alan vardır: `oid`, `payment_amount`, `currency`,
`is_approved_3d`, `is_approved`, `err_msg` ve `is_tc40_cb`. `user_id`, `bank`, `basket_item_count` ve eski
sürümlerdeki `client_ip` kurumdan gelmemiş, prototipin çalışması için araştırma sırasında üretilmiştir.
Bu alanlara dayanan sonuçlar gerçek veri bulgusu değildir. Tezdeki güncel çevrimdışı bulgular yalnızca
yedi alanı kullanan `scripts/evaluate_institution_data.py` ile üretilir; çıktısı
`docs/institution_data_results.json` dosyasındadır.

## Örnek (sentetik) kayıtlar

Aşağıdaki dosya tamamen uydurma, gerçek kayıtlarla hiçbir ilişkisi olmayan 9 örnek kayıt içerir:
[`data/ornek_sentetik_islemler.json`](../data/ornek_sentetik_islemler.json)

Betikleri bu örnek veriyle çalıştırmak için, ilgili betikteki `DATA_FILE` sabitini
`data/ornek_sentetik_islemler.json` olarak güncelleyin.
