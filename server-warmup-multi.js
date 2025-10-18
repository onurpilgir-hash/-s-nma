const fs = require("fs");
const path = require("path");
const express = require("express");
const http = require("http");
const socketIo = require("socket.io");
const nodemailer = require("nodemailer");
const csv = require("csv-parser");
const csvWriter = require("csv-write-stream");
const dotenv = require("dotenv");

dotenv.config();

const app = express();
const server = http.createServer(app);
const io = socketIo(server);

const PORT = process.env.PORT || 3000;

// === Public Klasörü ===
app.use(express.static(path.join(__dirname, "public")));

// === Konfig & Global Durumlar ===
let accounts = [];
let warmupStatus = {}; // { accountName: {day, sentToday, lastSend, nextAt, cursor} }
let timers = {}; // { accountName: timerId }
let recipients = []; // [{email, used}]
let isRunning = false;

// === Alıcı Listesini Oku (Tek Satır, Unique, Kullanım Bayraklı) ===
function loadRecipients() {
  return new Promise((resolve) => {
    recipients = [];
    const seen = new Set();
    
    // .env'den hedef e-posta adreslerini oku
    if (process.env.TARGET_EMAILS) {
      const targetEmails = process.env.TARGET_EMAILS.split(',')
        .map(email => email.trim())
        .filter(email => email);
      
      if (targetEmails.length > 0) {
        console.log(`[DEBUG] .env'den ${targetEmails.length} hedef e-posta yüklendi`);
        targetEmails.forEach(email => {
          if (!seen.has(email)) {
            recipients.push({ email, used: false });
            seen.add(email);
          }
        });
        resolve();
        return;
      }
    }
    
    // Eğer .env'de TARGET_EMAILS yoksa veya boşsa, mail_list.csv'den oku
    console.log("[DEBUG] mail_list.csv'den alıcılar yükleniyor...");
    fs.createReadStream("mail_list.csv", { encoding: 'utf8' })
      .pipe(csv())
      .on("data", (row) => {
        const email = row.email || Object.values(row)[0];
        if (email) {
          const mail = email.trim();
          if (mail && !seen.has(mail)) {
            recipients.push({ email: mail, used: false });
            seen.add(mail);
          }
        }
      })
      .on("end", () => {
        console.log(`[DEBUG] Toplam ${recipients.length} alıcı yüklendi`);
        resolve();
      })
      .on("error", (error) => {
        console.error("[HATA] mail_list.csv okunurken hata:", error);
        resolve(); // Hata olsa bile devam et
      });
  });
}

// === Hesapları Yükle ===
function loadAccounts() {
  try {
    const allAccounts = JSON.parse(fs.readFileSync("accounts.json", "utf8"));
    const selectedNames = process.env.SELECTED_ACCOUNTS || '';
    
    console.log(`[DEBUG] SELECTED_ACCOUNTS: "${selectedNames}"`);
    
    if (!selectedNames.trim()) {
      console.log("ℹ️  UYARI: Seçili hesap bulunamadı. Tüm etkin hesaplar kullanılacak.");
      accounts = allAccounts.filter(acc => acc.enabled);
    } else {
      // Seçili hesapları kullan
      const names = selectedNames.split(",").map(n => n.trim().toLowerCase()).filter(Boolean);
      console.log("[DEBUG] Aranan hesap isimleri:", names);
      
      accounts = allAccounts.filter(acc => {
        const isSelected = names.includes(acc.name.toLowerCase());
        if (isSelected && !acc.enabled) {
          console.warn(`⚠️  UYARI: ${acc.name} hesabı seçili ancak devre dışı bırakılmış!`);
        }
        return isSelected && acc.enabled;
      });
      
      if (accounts.length === 0) {
        console.error("❌ HATA: Seçilen hesaplardan hiçbiri etkin değil veya bulunamadı.");
        console.log("Mevcut hesaplar:", allAccounts.filter(a => a.enabled).map(a => a.name).join(", "));
      }
    }
    
    // Yüklenen hesapları göster
    if (accounts.length > 0) {
      console.log(`✅ ${accounts.length} hesap yüklendi:`);
      accounts.forEach((acc, index) => {
        console.log(`   ${index + 1}. ${acc.name} (${acc.user})`);
      });
    }
  } catch (error) {
    console.error("❌ Hesaplar yüklenirken hata oluştu:", error.message);
    accounts = [];
  }
}

// === Warmup Dosyasını Yükle/Kaydet ===
function loadWarmupStatus(account) {
  const file = `warmup-${account.name}.json`;
  if (fs.existsSync(file)) {
    try {
      warmupStatus[account.name] = JSON.parse(fs.readFileSync(file, "utf8"));
    } catch {
      warmupStatus[account.name] = {};
    }
  } else {
    warmupStatus[account.name] = {
      day: 1,
      sentToday: 0,
      lastSend: null,
      nextAt: null,
      cursor: 0,
    };
  }
}
function saveWarmupStatus(account) {
  const file = `warmup-${account.name}.json`;
  fs.writeFileSync(file, JSON.stringify(warmupStatus[account.name], null, 2));
}

// === Günlük Limit (Isınma Takvimi) ===
function getDailyLimit(day) {
  // Daha yavaş başlayan ısınma takvimi
  if (day <= 3) return 2;      // 1-3. gün: günde 2 mail
  if (day <= 6) return 3;      // 4-6. gün: günde 3 mail
  if (day <= 10) return 5;     // 7-10. gün: günde 5 mail
  if (day <= 15) return 8;     // 11-15. gün: günde 8 mail
  if (day <= 20) return 12;    // 16-20. gün: günde 12 mail
  if (day <= 25) return 15;    // 21-25. gün: günde 15 mail
  return 20;                   // 26+ gün: günde 20 mail
}

// === Gün Değişimi Kontrolü ===
function checkDayChange(account) {
  const now = new Date();
  const status = warmupStatus[account.name];
  if (!status.lastSend) return;
  let prev;
  if (typeof status.lastSend === "number") prev = new Date(status.lastSend);
  else prev = new Date(status.lastSend);
  if (
    now.getFullYear() !== prev.getFullYear() ||
    now.getMonth() !== prev.getMonth() ||
    now.getDate() !== prev.getDate()
  ) {
    status.day += 1;
    status.sentToday = 0;
    status.cursor = status.cursor || 0;
    saveWarmupStatus(account);
  }
}

// === Mail İçeriğini Oku ===
function getMailContent() {
  try {
    return fs.readFileSync("mail_body.txt", "utf8");
  } catch {
    return "<p>Mail içeriği bulunamadı.</p>";
  }
}

// === CSV Yazıcı ===
function appendToCSV(file, log) {
  const exists = fs.existsSync(file);
  const writer = csvWriter({ sendHeaders: !exists });
  writer.pipe(fs.createWriteStream(file, { flags: "a" }));
  writer.write(log);
  writer.end();
}

// === Hata Mesajını Kısa Türkçeye Çevir ===
function getShortError(err) {
  if (!err) return "Bilinmeyen hata";
  if (err.message && err.message.includes("Invalid login")) return "Geçersiz giriş bilgileri";
  if (err.message && err.message.includes("No recipients")) return "Alıcı bulunamadı";
  if (err.message && err.message.includes("Daily user sending limit exceeded")) return "Günlük limit aşıldı";
  return "Bilinmeyen hata";
}

// === SMTP Gönderim ===
async function sendMail(account, to) {
  try {
    console.log(`[${new Date().toISOString()}] Attempting to send mail from ${account.user} to ${to}`);
    
    const transporter = nodemailer.createTransport({
      host: account.host,
      port: account.port,
      secure: account.port === 465 || account.port === 587 ? true : false,
      auth: {
        user: account.user,
        pass: account.pass,
      },
      tls: {
        // Do not fail on invalid certs
        rejectUnauthorized: false
      },
      debug: true, // Enable debug logging
      logger: true // Log to console
    });

    // Verify connection configuration
    try {
      await transporter.verify();
      console.log(`[${new Date().toISOString()}] Server is ready to take our messages for ${account.user}`);
    } catch (verifyError) {
      console.error(`[${new Date().toISOString()}] SMTP Verify Error for ${account.user}:`, verifyError);
      return { ok: false, err: verifyError };
    }

    let content = getMailContent();
    const isHtml = /<html/i.test(content);
    const mailOptions = {
      from: `"${process.env.MAIL_FROM_NAME}" <${account.user}>`,
      to,
      subject: process.env.MAIL_SUBJECT,
      [isHtml ? "html" : "text"]: content,
      headers: {
        'X-Mailer': 'Node.js/Nodemailer',
        'X-Company': 'Fullmak Hidrolik',
        'X-Auto-Response-Suppress': 'OOF, AutoReply'
      }
    };

    const info = await transporter.sendMail(mailOptions);
    console.log(`[${new Date().toISOString()}] Message sent from ${account.user} to ${to}: ${info.messageId}`);
    return { ok: true, info };
    
  } catch (err) {
    console.error(`[${new Date().toISOString()}] Error sending mail from ${account.user} to ${to}:`, err);
    return { 
      ok: false, 
      err: {
        message: err.message,
        code: err.code,
        response: err.response,
        responseCode: err.responseCode,
        command: err.command
      }
    };
  }
}

// === Her Hesap için Timer Kur (Warmup Döngüsü) ===
function startAccountTimer(account) {
  if (timers[account.name]) clearTimeout(timers[account.name]);
  function scheduleNext() {
    if (!isRunning) return;
    checkDayChange(account);
    const status = warmupStatus[account.name];
    const dailyLimit = getDailyLimit(status.day);
    if (status.sentToday >= dailyLimit) {
      // Günlük limit doldu, ertesi güne kur
      const now = new Date();
      const tomorrow = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1, 0, 0, 5);
      const ms = tomorrow - now;
      status.nextAt = new Date(Date.now() + ms).toISOString();
      saveWarmupStatus(account);
      timers[account.name] = setTimeout(scheduleNext, ms);
      return;
    }

    // İLK BAŞLATMA İÇİN ANINDA GÖNDERİM
    let ms;
    if (status.sentToday === 0 && !status.lastSend) {
      ms = 1000; // başlatınca ilk mail hemen gitsin (1 saniye sonra)
      status.nextAt = new Date(Date.now() + ms).toISOString();
      saveWarmupStatus(account);
    } else {
      const interval = Math.floor((24 * 60 * 60 * 1000) / dailyLimit) / 3600; // Saati saniyeye çevir (test için)
      let now = Date.now();
      let nextAt = status.nextAt ? new Date(status.nextAt).getTime() : now + interval;
      if (nextAt < now) nextAt = now + 1000;
      ms = nextAt - now;
      status.nextAt = new Date(Date.now() + ms).toISOString();
      saveWarmupStatus(account);
    }
    timers[account.name] = setTimeout(() => accountSendStep(account), ms);
  }

  scheduleNext();
}

async function accountSendStep(account) {
  if (!isRunning) {
    console.log(`[${new Date().toISOString()}] Gönderim durduruldu, işlem iptal edildi`);
    return;
  }
  
  const status = warmupStatus[account.name];
  const dailyLimit = getDailyLimit(status.day || 1);
  
  console.log(`[${new Date().toISOString()}] ${account.user} için işlem başlatılıyor (Gün: ${status.day || 1}, Bugünkü Gönderim: ${status.sentToday || 0}/${dailyLimit})`);

  // --- Alıcı seç (ilk used:false, cursor'dan başla) ---
  let idx = status.cursor || 0;
  let found = -1;
  
  // Önce kullanılmayan alıcıları bul
  const unusedRecipients = recipients.map((r, i) => ({...r, index: i})).filter(r => !r.used);
  
  if (unusedRecipients.length === 0) {
    console.log(`[${new Date().toISOString()}] Kullanılmayan alıcı kalmadı`);
    io.emit("status", "TÜM ALICILAR KULLANILDI! Gönderim tamamlandı.");
    io.emit("error", `[${account.user}] Liste bitti, gönderim durduruluyor.`);
    
    // Bu hesabın timer'ını durdur
    if (timers[account.name]) {
      clearTimeout(timers[account.name]);
      delete timers[account.name];
    }
    
    // Tüm hesaplar bitti mi kontrol et
    const allDone = accounts.every(acc => {
      const st = warmupStatus[acc.name] || {};
      const cursor = st.cursor || 0;
      return cursor >= recipients.length || !recipients.slice(cursor).some(r => !r.used);
    });
    
    if (allDone) {
      isRunning = false;
      io.emit("status", "✅ TÜM HESAPLAR TAMAMLANDI! Gönderim durdu.");
      console.log("✅ TÜM ALICILAR KULLANILDI - GÖNDERİM TAMAMLANDI");
    }
    
    return;
  }
  
  // Sıradaki kullanıcıyı al
  found = unusedRecipients[0].index;
  const to = recipients[found].email;
  
  console.log(`[${new Date().toISOString()}] ${account.user} hesabından ${to} adresine mail gönderilecek`);
  
  // Alıcıyı kullanıldı olarak işaretle
  recipients[found].used = true;

  // --- Gönder ---
  const result = await sendMail(account, to);
  const nowStr = new Date().toISOString();

  if (result.ok) {
    status.sentToday += 1;
    status.lastSend = nowStr;
    status.cursor = found + 1;

    // Sonraki gönderim zamanı:
    const interval = Math.floor((24 * 60 * 60 * 1000) / dailyLimit);
    status.nextAt = new Date(Date.now() + interval).toISOString();

    appendToCSV("sent.csv", {
      timestamp: nowStr,
      from: account.user,
      to,
      subject: process.env.MAIL_SUBJECT,
    });
    io.emit("success", `[${nowStr.slice(11,19)}] ${account.user} → ${to}`);
  } else {
    const shortErr = getShortError(result.err);
    appendToCSV("errors.csv", {
      timestamp: nowStr,
      from: account.user,
      to,
      shortError: result.err.message || "Hata",
      turkishReason: shortErr,
    });
    io.emit("error", `${account.user} → ${to} (${shortErr})`);
    // Hata olsa bile, bir sonraki gönderim zamanı yine de güncellenmeli
    const interval = Math.floor((24 * 60 * 60 * 1000) / dailyLimit);
    status.nextAt = new Date(Date.now() + interval).toISOString();
  }
  saveWarmupStatus(account);

  // --- Paneli Güncelle ---
  pushPanelData();

  // --- Sonraki Gönderimi Planla ---
  startAccountTimer(account);
}

// === Panel Datasını Pushla ===
function pushPanelData() {
  io.emit("accounts",
    accounts.map(acc => {
      const status = warmupStatus[acc.name] || {};
      const dailyLimit = getDailyLimit(status.day || 1);
      const kalan = dailyLimit - (status.sentToday || 0);
      let kalanSaniye = "?";
      if (status.nextAt) {
        kalanSaniye = Math.max(0, Math.floor((new Date(status.nextAt).getTime() - Date.now())/1000));
      }
      // lastSend hem string hem numeric olabilir (eski dosyalar!)
      let lastSentVal = "-";
      if (status.lastSend) {
        if (typeof status.lastSend === "string") {
          lastSentVal = status.lastSend.slice(11, 19);
        } else if (typeof status.lastSend === "number") {
          lastSentVal = new Date(status.lastSend).toISOString().slice(11, 19);
        }
      }
      return {
        user: acc.user,
        sent: status.sentToday || 0,
        limit: dailyLimit,
        remaining: kalan >= 0 ? kalan : 0,
        dailyRemaining: Math.max(0, recipients.length - (status.cursor || 0)),
        lastSent: lastSentVal,
        timeLeft: kalanSaniye,
      };
    })
  );
}

// === Gönderimi Başlat ===
async function startAllTimers() {
  if (isRunning) {
    console.log("⚠️  Gönderim zaten başlatılmış durumda");
    return;
  }
  
  // Hesapları tekrar yükle
  loadAccounts();
  
  if (accounts.length === 0) {
    const errorMsg = "❌ Çalıştırılacak hesap bulunamadı. Lütfen .env dosyasında SELECTED_ACCOUNTS değerini kontrol edin.";
    console.error(errorMsg);
    io.emit("error", errorMsg);
    return;
  }
  
  console.log(`🚀 Gönderim başlatılıyor (${accounts.length} hesap ile)`);
  accounts.forEach(acc => console.log(`   - ${acc.name} (${acc.user})`));
  
  isRunning = true;
  io.emit("status", `Gönderim başlatılıyor (${accounts.length} hesap ile)...`);
  
  // Her hesap için timer'ı başlat
  accounts.forEach(acc => {
    // Önce bu hesabın durumunu yükle
    if (!warmupStatus[acc.name]) {
      loadWarmupStatus(acc);
    }
    startAccountTimer(acc);
  });
}

// === Gönderimi Durdur ===
function stopAllTimers() {
  isRunning = false;
  Object.values(timers).forEach(timer => clearTimeout(timer));
  io.emit("status", "Gönderim durduruldu.");
}

// === Resetleme ===
function resetSystem() {
  stopAllTimers();
  accounts.forEach(acc => {
    const file = `warmup-${acc.name}.json`;
    if (fs.existsSync(file)) fs.unlinkSync(file);
    warmupStatus[acc.name] = {
      day: 1,
      sentToday: 0,
      lastSend: null,
      nextAt: null,
      cursor: 0,
    };
    saveWarmupStatus(acc);
  });
  ["sent.csv", "errors.csv"].forEach(f => {
    if (fs.existsSync(f)) fs.unlinkSync(f);
  });
  recipients.forEach(r => r.used = false);
  io.emit("reset");
  io.emit("status", "Sistem sıfırlandı.");
  pushPanelData();
}

// === Her Gece 00:00'da Gün Güncelleme (Günlük Reset) ===
function nightlyReset() {
  const now = new Date();
  const msToMidnight = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1, 0, 0, 2) - now;
  setTimeout(() => {
    accounts.forEach(acc => {
      warmupStatus[acc.name].day += 1;
      warmupStatus[acc.name].sentToday = 0;
      saveWarmupStatus(acc);
    });
    recipients.forEach(r => r.used = false);
    pushPanelData();
    nightlyReset();
  }, msToMidnight);
}

// === Ana Akış ===
async function initAll() {
  loadAccounts();
  accounts.forEach(acc => loadWarmupStatus(acc));
  await loadRecipients();
  recipients.forEach(r => r.used = false);
  pushPanelData();
  nightlyReset();
}

// === Socket.io ===
io.on("connection", (socket) => {
  pushPanelData();
  socket.on("start", () => startAllTimers());
  socket.on("stop", () => stopAllTimers());
  socket.on("reset", () => resetSystem());
});

// === HTTP API (fetch ile uyumlu) ===
app.get("/start", (req, res) => { startAllTimers(); res.send("OK"); });
app.get("/stop", (req, res) => { stopAllTimers(); res.send("OK"); });
app.get("/reset", (req, res) => { resetSystem(); res.send("OK"); });

// Tüm hesapları gönder (seçici için)
app.get("/all-accounts", (req, res) => {
  const allAccounts = JSON.parse(fs.readFileSync("accounts.json", "utf8"));
  res.json(allAccounts);
});

// Seçimi kaydet
app.use(express.json());
app.post("/save-selection", (req, res) => {
  try {
    const selected = Array.isArray(req.body.accounts) ? req.body.accounts : [];
    const selectedStr = selected.join(",");
    
    console.log(`[DEBUG] Yeni hesap seçimi: ${selectedStr}`);
    
    // .env dosyasını oku veya oluştur
    let envContent = '';
    if (fs.existsSync('.env')) {
      envContent = fs.readFileSync(".env", "utf8");
    }
    
    // SELECTED_ACCOUNTS satırını güncelle veya ekle
    if (envContent.includes("SELECTED_ACCOUNTS=")) {
      envContent = envContent.replace(/SELECTED_ACCOUNTS=.*(\n|$)/, `SELECTED_ACCOUNTS=${selectedStr}\n`);
    } else {
      envContent += `\nSELECTED_ACCOUNTS=${selectedStr}\n`;
    }
    
    // .env dosyasını kaydet
    fs.writeFileSync(".env", envContent.trim() + '\n', 'utf8');
    
    // Ortam değişkenlerini güncelle
    process.env.SELECTED_ACCOUNTS = selectedStr;
    
    // Hesapları ve durumlarını yeniden yükle
    loadAccounts();
    accounts.forEach(acc => {
      if (!warmupStatus[acc.name]) {
        loadWarmupStatus(acc);
      }
    });
    
    // Paneli güncelle
    pushPanelData();
    
    res.json({ 
      success: true, 
      message: `✅ ${selected.length} hesap seçildi ve uygulandı!`,
      selectedAccounts: accounts.map(acc => acc.name)
    });
    
  } catch (error) {
    console.error("Seçim kaydedilirken hata:", error);
    res.status(500).json({ 
      success: false, 
      message: `❌ Seçim kaydedilemedi: ${error.message}` 
    });
  }
});

// Hesapları yeniden yükle
app.get("/reload-accounts", (req, res) => {
  try {
    // Önce .env'den güncel SELECTED_ACCOUNTS'ı oku
    if (fs.existsSync('.env')) {
      const envContent = fs.readFileSync(".env", "utf8");
      const match = envContent.match(/SELECTED_ACCOUNTS=([^\r\n]+)/);
      if (match) {
        process.env.SELECTED_ACCOUNTS = match[1].trim();
      }
    }
    
    // Hesapları yükle
    loadAccounts();
    
    // Her hesap için durumu yükle
    accounts.forEach(acc => {
      if (!warmupStatus[acc.name]) {
        loadWarmupStatus(acc);
      }
    });
    
    // Paneli güncelle
    pushPanelData();
    
    res.json({ 
      success: true, 
      message: `✅ ${accounts.length} hesap başarıyla yüklendi`,
      selectedAccounts: accounts.map(acc => ({
        name: acc.name,
        email: acc.user,
        enabled: acc.enabled
      }))
    });
    
  } catch (error) {
    console.error("Hesaplar yüklenirken hata:", error);
    res.status(500).json({ 
      success: false, 
      message: `❌ Hesaplar yüklenirken hata: ${error.message}` 
    });
  }
});

// === Uygulama Başlat ===
initAll().then(() => {
  server.listen(PORT, () => {
    console.log(`🌐 Web panel http://localhost:${PORT} adresinde çalışıyor`);
  });
});