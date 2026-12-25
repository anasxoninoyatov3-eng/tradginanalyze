# AI Trading Terminal

Jonli Binance grafigi, Gemini tahlili, ovozli yordamchi va xavfsiz (paper / testnet) savdo.
Haqiqiy pul bilan savdo qiladigan kod yo'q. Moliyaviy maslahat emas.

## Tuzilma

```
backend/
  main.py               FastAPI server, API, WebSocket, ishga tushirish
  market_data.py        Binance REST ma'lumotlari
  binance_stream.py     server tomonidagi jonli oqim (savdo kuzatuvi, Auto-Watch)
  indicators.py         EMA, RSI, MACD, ATR, Bollinger, signallar
  gemini_service.py     tahlil, savolni tushunish, Gemini ovozi, model almashinuvi
  elevenlabs_service.py ElevenLabs ovozi
  trader.py             paper simulyator va Futures Testnet
  config.py             .env sozlamalari
frontend/               index.html, app.js, voice.js, style.css, ikonlar
tests/test_terminal.py  oflayn testlar
data/                   SQLite savdo tarixi va HTTPS sertifikati (o'zi yaratiladi)
```

## O'rnatish (Windows, Python 3.10+)

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

## Ishga tushirish

`start.bat` ni ikki marta bosing yoki:

```powershell
.\.venv\Scripts\python backend\main.py
```

| Qayerdan | Manzil |
|---|---|
| Kompyuter | http://localhost:8000 |
| Telefon (bir xil Wi-Fi) | http://PC_IP:8000 |
| Telefonda mikrofon bilan | https://PC_IP:8443 |

Aniq manzillar va parol server oynasida yoziladi. Brauzerlar mikrofonga faqat HTTPS yoki localhost'da
ruxsat beradi, shuning uchun server o'zi imzolagan sertifikat yaratadi. Telefon ogohlantirish
ko'rsatadi: faqat o'z kompyuteringiz manzili ekanini tekshirib, davom eting.
Windows Firewall so'rasa, faqat "Private networks"ga ruxsat bering. Portlarni internetga ochmang.

## Render'ga joylashtirish

1. render.com ga GitHub bilan kiring, **New > Blueprint** ni bosib shu repozitoriyni tanlang (`render.yaml` o'qiladi).
2. `GEMINI_API_KEY`, `APP_PASSWORD` (kamida 12 belgi), `ELEVENLABS_API_KEY`, `ELEVENLABS_VOICE_ID` ni kiriting.
3. Berilgan `https://...onrender.com` manzilini oching.

Bepul tarifda server harakatsiz qolsa uxlaydi va `data/` dagi savdo tarixi saqlanmaydi: Auto-Watch va
Stop-Loss kuzatuvi uyqu paytida ishlamaydi.

## Avtopilot, yangi tangalar va eshitish rejimi

- **Avtopilot**: tangalar ro'yxatini indikatorlar bilan tekshiradi, eng aniq holatdagisini AI ga beradi va
  ishonch tanlangan chegaradan yuqori bo'lsa **faqat Paper (virtual)** savdo ochadi.
- Binance spotda yo'q tangalar (EVAA, AKE va boshqalar) **Gate.io USDT futures** ma'lumotidan olinadi.
- **Eshitish rejimi**: mikrofon doim tinglaydi, gapirib to'xtaganingizda savol yuboriladi.

## Savdo qoidalari

- Paper: virtual $10,000, komissiya 0.04%, leverage 5x gacha, spot narxi bo'yicha.
- Risk har savdoda 0.5–2% (kirish va stop orasidagi masofaga qarab hajm), ko'pi bilan 3 ta faol savdo.
- TP1 da yarmi yopiladi va stop kirish narxiga ko'chadi (faqat paper'da).
- Auto-Execute: ishonch 80% dan yuqori bo'lsa, faqat bias tomoniga. Kunlik zarar 5% ga yetsa to'xtaydi.
- Kutayotgan order narx zonaga yetganda bajariladi (ssenariydagi sham tasdig'i tekshirilmaydi),
  4 soatda bekor bo'ladi.
- Paper savdolar faqat server ishlab turganda kuzatiladi.
- Testnet: `.env` ga testnet kalitlarini yozing. Stop va TP birjaning o'zida turadi.

## Ovoz

ElevenLabs kaliti bo'lsa o'sha, bo'lmasa Gemini TTS, u ham ishlamasa brauzer ovozi.
Savol (ovoz yoki matn) Gemini orqali tushuniladi.

## Testlar

```powershell
.\.venv\Scripts\python -m unittest discover -s tests -v
```
