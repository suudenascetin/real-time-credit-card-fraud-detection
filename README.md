# Gerçek Zamanlı Kredi Kartı Dolandırıcılık Tespiti

Python, Apache Kafka, Apache Spark ve Random Forest kullanılarak geliştirilmiş gerçek zamanlı kredi kartı dolandırıcılık tespit sistemi.

Bu proje, gelen kredi kartı işlemlerini gerçek zamanlı olarak işleyerek potansiyel dolandırıcılık işlemlerini makine öğrenmesi ile tespit etmeyi amaçlamaktadır. İşlem verileri Kafka üzerinden aktarılır, Spark ile işlenir, eğitilmiş Random Forest modeli kullanılarak sınıflandırılır ve sonuçlar SQL veritabanında saklanarak interaktif bir dashboard üzerinden görüntülenir.

## Proje Hakkında

Kredi kartı dolandırıcılığı, finans sektöründeki önemli güvenlik sorunlarından biridir. İşlemlerin sürekli ve hızlı bir şekilde gerçekleştiği finansal sistemlerde, şüpheli hareketlerin mümkün olduğunca erken tespit edilmesi büyük önem taşır.

Bu proje kapsamında gerçek zamanlı veri işleme mimarisi oluşturulmuştur. Geçmiş kredi kartı işlem verileri kullanılarak eğitilen makine öğrenmesi modeli, sisteme gelen işlemleri analiz ederek dolandırıcılık olasılığını değerlendirmektedir.

## Sistem Mimarisi

Sistem aşağıdaki veri akışına göre tasarlanmıştır:

```text
Kredi Kartı Veri Seti
        |
        v
  Python Producer
        |
        v
   Apache Kafka
        |
        v
 Apache Spark
        |
        v
 Random Forest Modeli
        |
        v
   SQL Veritabanı
        |
        v
 İnteraktif Dashboard
```

## Kullanılan Teknolojiler

| Teknoloji | Kullanım Amacı |
|---|---|
| Python | Uygulama geliştirme ve veri işleme |
| Apache Kafka | Gerçek zamanlı veri akışı |
| Apache Spark | Akış verilerinin işlenmesi |
| Random Forest | Dolandırıcılık tespiti ve sınıflandırma |
| SQL | Tahmin sonuçlarının saklanması |
| Dashboard | Verilerin görselleştirilmesi ve analizi |

## Proje Dosya Yapısı

```text
real-time-credit-card-fraud-detection/
│
├── dashboard.py
├── producer.py
├── run_stream.py
├── stream_consumer.py
├── train.py
│
├── models/
│   └── random_forest/
│
├── data/
│   └── creditcard.csv
│
├── checkpoints/
│
└── README.md
```

*Not: Veri seti ve çalışma sırasında oluşturulan checkpoint dosyaları GitHub deposuna dahil edilmemiştir.*

## Proje Bileşenleri

### 1. Model Eğitimi (train.py)

- Kredi kartı işlem verileri kullanılarak Random Forest modeli eğitilir.
- Veri ön işleme ve model eğitimi gerçekleştirilir.
- Eğitilen model dolandırıcılık tahmini için hazırlanır.

### 2. Veri Üreticisi (producer.py)

- Veri setindeki kredi kartı işlemlerini okur.
- Gerçek zamanlı işlem akışını simüle eder.
- İşlem verilerini Apache Kafka topic'ine gönderir.

### 3. Akış Yönetimi (run_stream.py)

- Gerçek zamanlı veri işleme sürecini başlatır.
- Apache Spark tabanlı akış işlemlerini yönetir.

### 4. Veri Tüketicisi (stream_consumer.py)

- Kafka üzerinden gelen işlem verilerini tüketir.
- Akış işleme ve tahmin sürecinde görev alır.

### 5. Dashboard (dashboard.py)

- İşlem verilerini görselleştirir.
- Dolandırıcılık tespit sonuçlarını sunar.
- İşlenen işlemlerin analiz edilmesini sağlar.

## Veri Seti

Projede kredi kartı işlemlerine ait anonimleştirilmiş özellikleri ve dolandırıcılık etiketlerini içeren bir veri seti kullanılmaktadır.

Veri setindeki temel alanlar:

- `Time`: İşlemin gerçekleştiği zamana ilişkin bilgi.
- `Amount`: İşlem tutarı.
- `V1–V28`: Anonimleştirilmiş sayısal özellikler.
- `Class`: İşlem sınıfı (0 = Normal işlem, 1 = Dolandırıcılık).

Veri seti boyutu nedeniyle GitHub deposuna eklenmemiştir. Projeyi çalıştırmak için veri setinin ayrıca indirilerek `data/` klasörüne yerleştirilmesi gerekmektedir.

## Temel Özellikler

- Gerçek zamanlı kredi kartı işlem simülasyonu.
- Apache Kafka ile veri akışı yönetimi.
- Apache Spark ile akış verilerinin işlenmesi.
- Random Forest tabanlı dolandırıcılık tespiti.
- SQL veritabanında tahmin sonuçlarının saklanması.
- İnteraktif dashboard üzerinden veri analizi.

## Kurulum ve Çalıştırma

### Gereksinimler

- Python
- Apache Kafka
- Apache Spark
- Uyumlu bir SQL veritabanı
- Gerekli Python kütüphaneleri

### Projeyi Klonlama

```bash
git clone https://github.com/suudenascetin/real-time-credit-card-fraud-detection.git
```

Proje dizinine geçiş:

```bash
cd real-time-credit-card-fraud-detection
```

Gerekli Python kütüphanelerini yükleme:

```bash
pip install -r requirements.txt
```

Uygulamayı çalıştırmadan önce veri setinin, Kafka, Spark ve SQL bağlantılarının yapılandırılması gerekmektedir.

## Gelecekte Yapılabilecek Geliştirmeler

- Dolandırıcılık tespit performansının iyileştirilmesi.
- Farklı makine öğrenmesi algoritmalarının değerlendirilmesi.
- Dashboard görselleştirmelerinin geliştirilmesi.
- Veri akışı mimarisinin ölçeklenebilirliğinin artırılması.
- Sistem izleme ve performans değerlendirme mekanizmalarının eklenmesi.



GitHub: [@suudenascetin](https://github.com/suudenascetin)
