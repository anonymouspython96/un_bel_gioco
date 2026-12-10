/* ==========================================================================
      1. CONFIGURAZIONE BROKER MQTT WSS (FAILOVER AUTOMATICO)
      ========================================================================== */
const MQTT_BROKERS = [
    { name: 'EMQX', url: 'wss://broker.emqx.io:8084/mqtt' },
    { name: 'HiveMQ', url: 'wss://broker.hivemq.com:8884/mqtt' }
];

const AVATARS = [
    { emoji: '🦊', color: '#00e5ff' },
    { emoji: '🚀', color: '#a855f7' },
    { emoji: '🐉', color: '#10b981' },
    { emoji: '⚡', color: '#f59e0b' },
    { emoji: '👾', color: '#f43f5e' },
    { emoji: '🦅', color: '#38bdf8' }
];

const TEXT_LIBRARY = {
    it: {
        normal: [
            "La tecnologia cambia il modo in cui lavoriamo e comunichiamo ogni giorno. Scrivere velocemente alla tastiera permette di trasformare le idee in parole senza perdere il ritmo del pensiero.",
            "Nel cuore della città vecchia le strade di pietra raccontano storie antiche. Il profumo del caffè appena fatto si mescola alla brezza del mattino mentre i negozi aprono le serrande.",
            "Allenare la mente e le dita richiede costanza e precisione. Non conta soltanto premere i tasti in fretta, ma mantenere una postura rilassata e ridurre al minimo gli errori di battitura.",
            "Le montagne si stagliano nitide contro il cielo azzurro dopo il temporale estivo. Un sentiero silenzioso attraversa il bosco di pini e conduce fino al rifugio affacciato sulla valle.",
            "La musica ha il potere straordinario di evocare ricordi lontani in un solo istante. Ogni nota costruisce un ponte invisibile tra le emozioni di chi suona e quelle di chi ascolta.",
            "La ricetta della nonna (esempio)."
        ],
        hard: [
            "Nel 2026, più del 78% delle comunicazioni digitali avviene in tempo reale: velocità, precisione (almeno il 97%) e chiarezza sono fondamentali! Perché rischiare errori banali?",
            "L'intelligenza artificiale — sviluppata tra il 1956 e oggi — elabora milioni di dati al secondo; tuttavia, la creatività umana resta insostituibile per risolvere problemi complessi.",
            "Attenzione: il volo AZ-409 per Torino partirà alle 14:35 dal gate B12! Assicurati di avere con te documento d'identità, carta d'imbarco e bagaglio a mano (max 8 kg)."
        ]
    },
    en: {
        normal: [
            "Typing quickly and accurately is a modern superpower that saves hours every week. When your fingers find the keys without hesitation, your mind stays focused on solving creative problems.",
            "A quiet breeze moved across the harbor as the first golden rays of sunlight touched the water. Small fishing boats gently rocked beside the wooden pier while seagulls circled overhead.",
            "Great software is built through steady iteration, clear thinking, and attention to small details. Every clean line of code makes the next feature easier to design and maintain.",
            "Exploring a new city on foot reveals hidden cafes, lively bookstores, and unexpected street art. Sometimes the best memories come from turning down a street you never planned to visit.",
            "Consistency beats intensity when learning any new skill. Practicing for ten focused minutes every day builds stronger muscle memory than a single exhausting session once a month."
        ],
        hard: [
            "In 2026, over 84% of web traffic runs through encrypted HTTPS/3 connections; latency dropped by 42.5% compared to 2018! Can your typing speed keep up with 95+ WPM?",
            "Warning: Server #07 (eu-west-1) reached 92.8% CPU load at 09:15:42 UTC. Please verify the config.json file, restart the worker queue, and log ticket ID #4821-B.",
            "\"Simplicity is prerequisite for reliability,\" wrote Edsger W. Dijkstra in 1975 — a timeless rule for engineers building high-performance systems under tight deadlines."
        ]
    }
};

/* ==========================================================================
   2. STATO LOCALE & LOCALSTORAGE (ONLY GUESTS)
   ========================================================================== */
const STORAGE_KEY = 'typeclash_guest_v4';

function loadGuestData() {
    try {
        const raw = localStorage.getItem(STORAGE_KEY);
        if (raw) return JSON.parse(raw);
    } catch (_) { }
    return {
        playerId: 'g-' + Math.random().toString(36).slice(2, 10) + Date.now().toString(36).slice(-4),
        name: 'Ospite' + Math.floor(100 + Math.random() * 900),
        avatarIdx: Math.floor(Math.random() * AVATARS.length),
        stats: { bestWpm: 0, avgWpm: 0, avgAcc: 0, gamesPlayed: 0, wins: 0 }
    };
}

let guest = loadGuestData();
function saveGuestData() {
    try { localStorage.setItem(STORAGE_KEY, JSON.stringify(guest)); } catch (_) { }
}

// Stato MQTT / Trasporto
let mqttClient = null;
let currentBrokerIdx = 0;
let mqttConnected = false;
let activeTopic = null;
let transportMode = 'mqtt'; // 'mqtt' (cross-PC su Netlify) | 'local' (fallback BroadcastChannel in Canvas)
let localChannel = null;

// Stato Stanza
let isBotMode = false;
let isHost = false;
let roomCode = null;
let roomState = null; // { code, hostId, settings, status, raceId, text, players: [], chat: [] }
let currentRaceId = null;

// Handshake & Heartbeat timers
let joinRetryTimer = null;
let joinAttempts = 0;
let pingInterval = null;
let hostCleanupInterval = null;

// Stato Motore Typing
let raceText = '';
let typedChars = [];
let totalKeystrokes = 0;
let totalErrors = 0;
let currentCombo = 0;
let raceActive = false;
let raceFinished = false;
let raceStartTime = 0;
let timerInterval = null;
let countdownInterval = null;
let botInterval = null;
let lastProgressPublish = 0;
let wpmTimeline = [];

/* ==========================================================================
   3. RIFERIMENTI DOM
   ========================================================================== */
const views = {
    home: document.getElementById('viewHome'),
    waiting: document.getElementById('viewWaiting'),
    arena: document.getElementById('viewArena'),
    results: document.getElementById('viewResults')
};

const el = {
    connPill: document.getElementById('connPill'),
    connStatusText: document.getElementById('connStatusText'),
    btnRetryConn: document.getElementById('btnRetryConn'),
    btnAudioToggle: document.getElementById('btnAudioToggle'),

    myAvatarPreview: document.getElementById('myAvatarPreview'),
    nicknameInput: document.getElementById('nicknameInput'),
    avatarPicker: document.getElementById('avatarPicker'),
    statBestWpm: document.getElementById('statBestWpm'),
    statAvgWpm: document.getElementById('statAvgWpm'),
    statAvgAcc: document.getElementById('statAvgAcc'),
    statWins: document.getElementById('statWins'),

    createRoomForm: document.getElementById('createRoomForm'),
    roomLangSelect: document.getElementById('roomLangSelect'),
    roomModeSelect: document.getElementById('roomModeSelect'),
    roomDiffSelect: document.getElementById('roomDiffSelect'),
    roomMaxPlayersSelect: document.getElementById('roomMaxPlayersSelect'),

    joinCodeForm: document.getElementById('joinCodeForm'),
    joinCodeInput: document.getElementById('joinCodeInput'),

    botSetupForm: document.getElementById('botSetupForm'),
    botLangSelect: document.getElementById('botLangSelect'),
    botModeSelect: document.getElementById('botModeSelect'),
    botDiffSelect: document.getElementById('botDiffSelect'),
    botCountSelect: document.getElementById('botCountSelect'),

    waitingRoomCode: document.getElementById('waitingRoomCode'),
    waitingRoomMeta: document.getElementById('waitingRoomMeta'),
    waitingPlayersList: document.getElementById('waitingPlayersList'),
    btnCopyCode: document.getElementById('btnCopyCode'),
    btnCopyInvite: document.getElementById('btnCopyInvite'),
    btnToggleReady: document.getElementById('btnToggleReady'),
    btnStartRace: document.getElementById('btnStartRace'),
    btnLeaveWaiting: document.getElementById('btnLeaveWaiting'),
    waitingChatMessages: document.getElementById('waitingChatMessages'),
    waitingChatForm: document.getElementById('waitingChatForm'),
    waitingChatInput: document.getElementById('waitingChatInput'),

    arenaBadges: document.getElementById('arenaBadges'),
    btnExitArena: document.getElementById('btnExitArena'),
    raceTracks: document.getElementById('raceTracks'),
    liveWpm: document.getElementById('liveWpm'),
    liveAcc: document.getElementById('liveAcc'),
    liveErrors: document.getElementById('liveErrors'),
    liveCombo: document.getElementById('liveCombo'),
    liveTimer: document.getElementById('liveTimer'),
    liveTimerLbl: document.getElementById('liveTimerLbl'),
    typingCard: document.getElementById('typingCard'),
    chkTolerateAccents: document.getElementById('chkTolerateAccents'),
    typingTextInner: document.getElementById('typingTextInner'),
    hiddenTypingInput: document.getElementById('hiddenTypingInput'),
    focusOverlay: document.getElementById('focusOverlay'),

    countdownOverlay: document.getElementById('countdownOverlay'),
    countdownNumber: document.getElementById('countdownNumber'),

    modalJoining: document.getElementById('modalJoining'),
    joiningStatusMsg: document.getElementById('joiningStatusMsg'),
    btnCancelJoin: document.getElementById('btnCancelJoin'),

    podiumContainer: document.getElementById('podiumContainer'),
    resultsTableBody: document.getElementById('resultsTableBody'),
    wpmChartCanvas: document.getElementById('wpmChartCanvas'),
    btnRematch: document.getElementById('btnRematch'),
    btnResultsHome: document.getElementById('btnResultsHome'),

    toastContainer: document.getElementById('toastContainer')
};

/* ==========================================================================
   4. WEB AUDIO API (EFFETTI SONORI)
   ========================================================================== */
let soundEnabled = true;
let audioCtx = null;

function playSound(type) {
    if (!soundEnabled) return;
    try {
        if (!audioCtx) audioCtx = new (window.AudioContext || window.webkitAudioContext)();
        if (audioCtx.state === 'suspended') audioCtx.resume();
        const now = audioCtx.currentTime;

        if (type === 'key') {
            const osc = audioCtx.createOscillator();
            const gain = audioCtx.createGain();
            osc.type = 'triangle';
            osc.frequency.setValueAtTime(520 + Math.random() * 80, now);
            osc.frequency.exponentialRampToValueAtTime(160, now + 0.025);
            gain.gain.setValueAtTime(0.055, now);
            gain.gain.exponentialRampToValueAtTime(0.001, now + 0.03);
            osc.connect(gain); gain.connect(audioCtx.destination);
            osc.start(now); osc.stop(now + 0.03);
        } else if (type === 'error') {
            const osc = audioCtx.createOscillator();
            const gain = audioCtx.createGain();
            osc.type = 'sawtooth';
            osc.frequency.setValueAtTime(170, now);
            osc.frequency.linearRampToValueAtTime(110, now + 0.08);
            gain.gain.setValueAtTime(0.085, now);
            gain.gain.exponentialRampToValueAtTime(0.001, now + 0.09);
            osc.connect(gain); gain.connect(audioCtx.destination);
            osc.start(now); osc.stop(now + 0.09);
        } else if (type === 'beep' || type === 'go') {
            const osc = audioCtx.createOscillator();
            const gain = audioCtx.createGain();
            osc.type = 'sine';
            osc.frequency.setValueAtTime(type === 'go' ? 880 : 440, now);
            gain.gain.setValueAtTime(0.13, now);
            gain.gain.exponentialRampToValueAtTime(0.001, now + (type === 'go' ? 0.28 : 0.14));
            osc.connect(gain); gain.connect(audioCtx.destination);
            osc.start(now); osc.stop(now + (type === 'go' ? 0.28 : 0.14));
        } else if (type === 'win') {
            [523.25, 659.25, 783.99, 1046.5].forEach((freq, idx) => {
                const osc = audioCtx.createOscillator();
                const gain = audioCtx.createGain();
                osc.type = 'triangle';
                osc.frequency.setValueAtTime(freq, now + idx * 0.09);
                gain.gain.setValueAtTime(0.13, now + idx * 0.09);
                gain.gain.exponentialRampToValueAtTime(0.001, now + idx * 0.09 + 0.28);
                osc.connect(gain); gain.connect(audioCtx.destination);
                osc.start(now + idx * 0.09); osc.stop(now + idx * 0.09 + 0.28);
            });
        }
    } catch (_) { }
}

el.btnAudioToggle.addEventListener('click', () => {
    soundEnabled = !soundEnabled;
    el.btnAudioToggle.textContent = soundEnabled ? '🔊' : '🔇';
    showToast(soundEnabled ? 'Suoni attivati' : 'Suoni disattivati');
});

/* ==========================================================================
   5. UTILITÀ UI & HELPER
   ========================================================================== */
function showView(name) {
    Object.entries(views).forEach(([k, node]) => node.classList.toggle('hidden', k !== name));
}

function showToast(msg, type = 'info') {
    const t = document.createElement('div');
    t.className = `toast ${type}`;
    t.textContent = msg;
    el.toastContainer.appendChild(t);
    setTimeout(() => {
        t.style.opacity = '0';
        setTimeout(() => t.remove(), 220);
    }, 3400);
}

function escapeHtml(str) {
    return String(str || '').replace(/[&<>"']/g, m => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[m]));
}

function copyTextToClipboard(text, successMsg) {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try {
        document.execCommand('copy');
        showToast(successMsg, 'success');
    } catch (_) {
        showToast('Copia manuale: ' + text, 'warning');
    }
    document.body.removeChild(ta);
}

function generateRoomCode() {
    // Esclude caratteri ambigui: 0, O, 1, I, L
    const chars = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
    let out = '';
    for (let i = 0; i < 6; i++) out += chars[Math.floor(Math.random() * chars.length)];
    return out;
}

function langLabel(lang) {
    return lang === 'it' ? '🇮🇹 Italiano' : lang === 'en' ? '🇬🇧 English' : '🌍 Misto';
}

function modeLabel(mode) {
    return mode === 'race' ? '🏁 Gara di Testo' : mode === 'time30' ? '⏱️ Sprint 30s' : '⏱️ Sprint 60s';
}

function pickRaceText(lang, difficulty, mode) {
    const targetLen = mode === 'time60' ? 480 : (mode === 'time30' ? 300 : 180);
    let pool = lang === 'mixed'
        ? [...TEXT_LIBRARY.it[difficulty], ...TEXT_LIBRARY.en[difficulty]]
        : [...TEXT_LIBRARY[lang][difficulty]];
    for (let i = pool.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [pool[i], pool[j]] = [pool[j], pool[i]];
    }
    let result = pool[0];
    let idx = 1;
    while (result.length < targetLen && idx < pool.length) {
        result += ' ' + pool[idx++];
    }
    return result;
}

function normalizeChar(ch, tolerateAccents) {
    if (!tolerateAccents) return ch;
    return ch.normalize('NFD').replace(/[\u0300-\u036f]/g, '');
}

function getMyAvatar() {
    return AVATARS[guest.avatarIdx] || AVATARS[0];
}

function updateGuestUI() {
    el.nicknameInput.value = guest.name;
    const av = getMyAvatar();
    el.myAvatarPreview.textContent = av.emoji;
    el.myAvatarPreview.style.background = av.color;
    el.statBestWpm.textContent = guest.stats.bestWpm || 0;
    el.statAvgWpm.textContent = guest.stats.avgWpm || 0;
    el.statAvgAcc.textContent = (guest.stats.avgAcc || 0) + '%';
    el.statWins.textContent = guest.stats.wins || 0;
}

function initAvatarPicker() {
    el.avatarPicker.innerHTML = '';
    AVATARS.forEach((av, idx) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'avatar-opt' + (idx === guest.avatarIdx ? ' selected' : '');
        btn.textContent = av.emoji;
        btn.style.background = av.color + '26';
        btn.addEventListener('click', () => {
            guest.avatarIdx = idx;
            saveGuestData();
            updateGuestUI();
            initAvatarPicker();
        });
        el.avatarPicker.appendChild(btn);
    });
}

el.nicknameInput.addEventListener('input', () => {
    const val = el.nicknameInput.value.trim();
    if (val) {
        guest.name = val;
        saveGuestData();
    }
});

function recordLocalStats(wpm, acc, won) {
    const s = guest.stats;
    const n = s.gamesPlayed || 0;
    s.gamesPlayed = n + 1;
    if (won) s.wins = (s.wins || 0) + 1;
    if (wpm > (s.bestWpm || 0)) s.bestWpm = wpm;
    s.avgWpm = Math.round(((s.avgWpm || 0) * n + wpm) / (n + 1));
    s.avgAcc = Math.round(((s.avgAcc || 0) * n + acc) / (n + 1));
    saveGuestData();
    updateGuestUI();
}

/* ==========================================================================
   6. CONNESSIONE MQTT OVER WSS CON FAILOVER + FALLBACK CANVAS
   ========================================================================== */
function isTransportReady() {
    return (transportMode === 'mqtt' && mqttConnected) || transportMode === 'local';
}

function setConnBadge(state, text) {
    el.connPill.className = 'conn-pill ' + state;
    el.connStatusText.textContent = text;
    el.btnRetryConn.classList.toggle('hidden', state === 'online');
}

function enableLocalFallback(reason) {
    transportMode = 'local';
    mqttConnected = false;
    if (mqttClient) {
        try { mqttClient.end(true); } catch (_) { }
        mqttClient = null;
    }
    if (!localChannel && typeof BroadcastChannel !== 'undefined') {
        try {
            localChannel = new BroadcastChannel('typeclash-net-v4-local');
            localChannel.onmessage = (ev) => {
                if (!ev.data || ev.data.topic !== activeTopic) return;
                handleMqttMessage(ev.data.msg);
            };
        } catch (_) { }
    }
    setConnBadge('online', '● Preview Locale (Online su Netlify)');
    console.info('TypeClash fallback locale attivo:', reason);
}

function canOpenWebSocket(url) {
    try {
        if (typeof WebSocket === 'undefined') return false;
        const probe = new WebSocket(url);
        probe.onerror = () => { };
        probe.close();
        return true;
    } catch (err) {
        return false;
    }
}

function connectMqtt(brokerIdx = 0) {
    if (typeof mqtt === 'undefined') {
        enableLocalFallback('Libreria MQTT non caricata');
        return;
    }

    if (mqttClient) {
        try { mqttClient.end(true); } catch (_) { }
        mqttClient = null;
    }

    currentBrokerIdx = brokerIdx % MQTT_BROKERS.length;
    const broker = MQTT_BROKERS[currentBrokerIdx];

    // Verifica preventiva per evitare SecurityError non gestiti in Canvas/sandbox
    if (!canOpenWebSocket(broker.url)) {
        enableLocalFallback('WebSocket bloccati dalla sandbox Canvas');
        return;
    }

    transportMode = 'mqtt';
    mqttConnected = false;
    setConnBadge('reconnecting', `● Connessione (${broker.name})...`);

    const clientId = 'tc_' + guest.playerId + '_' + Math.random().toString(16).slice(2, 6);
    let client;
    try {
        client = mqtt.connect(broker.url, {
            clientId,
            clean: true,
            connectTimeout: 5500,
            reconnectPeriod: 0 // gestiamo noi il failover deterministico tra broker
        });
    } catch (err) {
        enableLocalFallback('Connessione WebSocket non consentita');
        return;
    }
    mqttClient = client;

    let settled = false;
    const failoverTimer = setTimeout(() => {
        if (!settled && !mqttConnected) {
            settled = true;
            try { client.end(true); } catch (_) { }
            if (brokerIdx + 1 < MQTT_BROKERS.length) {
                connectMqtt(brokerIdx + 1);
            } else {
                setConnBadge('offline', '● Offline · Server irraggiungibili');
            }
        }
    }, 6000);

    client.on('connect', () => {
        settled = true;
        clearTimeout(failoverTimer);
        mqttConnected = true;
        setConnBadge('online', `● Connesso · Online (${broker.name})`);
        if (activeTopic) {
            client.subscribe(activeTopic);
        }
    });

    client.on('message', (topic, payload) => {
        if (topic !== activeTopic) return;
        try {
            const msg = JSON.parse(payload.toString());
            handleMqttMessage(msg);
        } catch (err) {
            console.warn('Pacchetto MQTT non valido:', err);
        }
    });

    client.on('error', (err) => {
        if (err && (err.name === 'SecurityError' || String(err.message || '').includes('not allowed'))) {
            settled = true;
            clearTimeout(failoverTimer);
            enableLocalFallback('SecurityError su WebSocket');
            return;
        }
        if (!settled) {
            settled = true;
            clearTimeout(failoverTimer);
            try { client.end(true); } catch (_) { }
            if (brokerIdx + 1 < MQTT_BROKERS.length) {
                connectMqtt(brokerIdx + 1);
            } else {
                setConnBadge('offline', '● Offline');
            }
        }
    });

    client.on('close', () => {
        if (transportMode === 'mqtt' && mqttConnected) {
            mqttConnected = false;
            setConnBadge('reconnecting', '● Riconnessione...');
            setTimeout(() => connectMqtt(currentBrokerIdx), 2000);
        }
    });
}

el.btnRetryConn.addEventListener('click', () => connectMqtt(0));

function publishRoomMsg(payload) {
    if (!activeTopic) return;
    const packet = { ...payload, senderId: guest.playerId };
    if (transportMode === 'local') {
        if (localChannel) {
            try { localChannel.postMessage({ topic: activeTopic, msg: packet }); } catch (_) { }
        }
        return;
    }
    if (!mqttClient || !mqttConnected) return;
    try {
        mqttClient.publish(activeTopic, JSON.stringify(packet));
    } catch (_) { }
}

function subscribeToRoom(code) {
    const topic = `typeclash-net-v4/room/${code}`;
    if (transportMode === 'mqtt' && activeTopic && mqttClient && mqttConnected) {
        try { mqttClient.unsubscribe(activeTopic); } catch (_) { }
    }
    activeTopic = topic;
    if (transportMode === 'mqtt' && mqttClient && mqttConnected) {
        mqttClient.subscribe(activeTopic);
    }
}

/* ==========================================================================
   7. PROTOCOLLO STANZA ROBUSTO (HOST & GUEST)
   ========================================================================== */
function makePlayerObj() {
    const av = getMyAvatar();
    return {
        playerId: guest.playerId,
        name: guest.name || 'Ospite',
        emoji: av.emoji,
        color: av.color,
        ready: isHost,
        progress: 0,
        wpm: 0,
        accuracy: 100,
        errors: 0,
        finished: false,
        finishTimeMs: 0,
        lastSeen: Date.now()
    };
}

// Crea Stanza (Host)
el.createRoomForm.addEventListener('submit', (e) => {
    e.preventDefault();
    if (!isTransportReady()) {
        showToast('Attendi la connessione Online o clicca Riprova.', 'warning');
        return;
    }
    const nick = el.nicknameInput.value.trim();
    if (!nick) {
        showToast('Inserisci prima un Nickname.', 'warning');
        el.nicknameInput.focus();
        return;
    }
    guest.name = nick;
    saveGuestData();

    stopAllRoomActivity();
    isBotMode = false;
    isHost = true;
    roomCode = generateRoomCode();
    subscribeToRoom(roomCode);

    roomState = {
        code: roomCode,
        hostId: guest.playerId,
        settings: {
            lang: el.roomLangSelect.value,
            mode: el.roomModeSelect.value,
            difficulty: el.roomDiffSelect.value,
            maxPlayers: parseInt(el.roomMaxPlayersSelect.value, 10)
        },
        status: 'waiting',
        raceId: null,
        text: '',
        players: [makePlayerObj()],
        chat: []
    };

    startHeartbeatLoops();
    showView('waiting');
    renderWaitingRoom();
    showToast(`Stanza #${roomCode} creata! Condividi il codice.`, 'success');
});

// Entra con Codice (Guest) + Handshake affidabile
el.joinCodeForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const code = el.joinCodeInput.value.trim().toUpperCase();
    if (code.length < 4) return;
    startJoinHandshake(code);
});

function startJoinHandshake(code) {
    if (!isTransportReady()) {
        showToast('Non sei connesso al server Online. Riprova tra un attimo.', 'warning');
        return;
    }
    const nick = el.nicknameInput.value.trim();
    if (!nick) {
        showToast('Inserisci prima un Nickname.', 'warning');
        el.nicknameInput.focus();
        return;
    }
    guest.name = nick;
    saveGuestData();

    stopAllRoomActivity();
    isBotMode = false;
    isHost = false;
    roomCode = code;
    roomState = null;
    subscribeToRoom(roomCode);

    el.modalJoining.classList.remove('hidden');
    joinAttempts = 0;

    const sendReq = () => {
        joinAttempts++;
        el.joiningStatusMsg.textContent = `Ricerca stanza #${roomCode} (tentativo ${joinAttempts}/6)...`;
        publishRoomMsg({
            type: 'JOIN_REQ',
            player: makePlayerObj()
        });

        if (joinAttempts >= 6) {
            clearInterval(joinRetryTimer);
            joinRetryTimer = null;
            setTimeout(() => {
                if (!roomState) {
                    el.modalJoining.classList.add('hidden');
                    stopAllRoomActivity();
                    showToast('Stanza non trovata o Host non connesso. Verifica il codice e riprova.', 'error');
                }
            }, 1100);
        }
    };

    // Invia subito e ripeti ogni 1.2s
    setTimeout(sendReq, 150);
    joinRetryTimer = setInterval(sendReq, 1200);
}

el.btnCancelJoin.addEventListener('click', () => {
    el.modalJoining.classList.add('hidden');
    stopAllRoomActivity();
});

function broadcastStateSync() {
    if (!isHost || !roomState) return;
    publishRoomMsg({ type: 'STATE_SYNC', state: roomState });
}

function startHeartbeatLoops() {
    if (pingInterval) clearInterval(pingInterval);
    pingInterval = setInterval(() => {
        if (!isBotMode && roomCode) {
            publishRoomMsg({ type: 'PING', playerId: guest.playerId });
        }
    }, 3000);

    if (isHost) {
        if (hostCleanupInterval) clearInterval(hostCleanupInterval);
        hostCleanupInterval = setInterval(() => {
            if (!isHost || !roomState) return;
            const now = Date.now();
            const before = roomState.players.length;
            roomState.players = roomState.players.filter(p => p.playerId === guest.playerId || (now - (p.lastSeen || now)) < 12000);
            if (roomState.players.length !== before) {
                broadcastStateSync();
                if (roomState.status === 'waiting') renderWaitingRoom();
                else if (roomState.status === 'racing') renderRaceTracks();
            }
        }, 3000);
    }
}

function handleMqttMessage(msg) {
    if (!msg || !msg.type) return;

    // 1) Messaggi gestiti dall'HOST
    if (isHost && roomState) {
        if (msg.type === 'JOIN_REQ' && msg.player) {
            const exists = roomState.players.find(p => p.playerId === msg.player.playerId);
            if (!exists) {
                if (roomState.status !== 'waiting' || roomState.players.length >= roomState.settings.maxPlayers) {
                    publishRoomMsg({
                        type: 'JOIN_REJECT',
                        targetId: msg.player.playerId,
                        reason: roomState.status !== 'waiting' ? 'La gara è già iniziata.' : 'Stanza piena.'
                    });
                    return;
                }
                roomState.players.push({ ...msg.player, ready: false, lastSeen: Date.now() });
            } else {
                exists.lastSeen = Date.now();
            }
            broadcastStateSync();
            renderWaitingRoom();
        } else if (msg.type === 'READY_TOGGLE' && msg.playerId) {
            const p = roomState.players.find(x => x.playerId === msg.playerId);
            if (p) {
                p.ready = !p.ready;
                p.lastSeen = Date.now();
                broadcastStateSync();
                renderWaitingRoom();
            }
        } else if (msg.type === 'CHAT' && msg.text) {
            roomState.chat = [...(roomState.chat || []).slice(-35), { author: msg.author, text: msg.text }];
            broadcastStateSync();
            renderWaitingRoom();
        } else if (msg.type === 'PING' && msg.playerId) {
            const p = roomState.players.find(x => x.playerId === msg.playerId);
            if (p) p.lastSeen = Date.now();
        } else if (msg.type === 'LEAVE' && msg.playerId) {
            roomState.players = roomState.players.filter(x => x.playerId !== msg.playerId);
            broadcastStateSync();
            if (roomState.status === 'waiting') renderWaitingRoom();
            else renderRaceTracks();
        }
    }

    // 2) Messaggi gestiti dal GUEST
    if (!isHost) {
        if (msg.type === 'JOIN_REJECT' && msg.targetId === guest.playerId) {
            el.modalJoining.classList.add('hidden');
            stopAllRoomActivity();
            showToast(msg.reason || 'Impossibile entrare nella stanza.', 'error');
            return;
        }

        if (msg.type === 'STATE_SYNC' && msg.state) {
            const amInRoom = (msg.state.players || []).some(p => p.playerId === guest.playerId);
            if (!amInRoom) return;

            const firstSync = !roomState;
            roomState = msg.state;

            if (firstSync) {
                if (joinRetryTimer) { clearInterval(joinRetryTimer); joinRetryTimer = null; }
                el.modalJoining.classList.add('hidden');
                startHeartbeatLoops();
                showToast(`Entrato nella stanza #${roomCode}!`, 'success');
            }

            if (roomState.status === 'waiting') {
                stopTypingTimers();
                showView('waiting');
                renderWaitingRoom();
            } else if (roomState.status === 'finished') {
                if (!raceFinished) finishMyRace(false);
                showView('results');
                renderResultsView();
            }
        }
    }

    // 3) Messaggi gestiti da TUTTI (Host + Guest)
    if (msg.type === 'RACE_START' && roomState && msg.raceId !== currentRaceId) {
        currentRaceId = msg.raceId;
        roomState.status = 'racing';
        roomState.raceId = msg.raceId;
        roomState.text = msg.text;
        roomState.settings = msg.settings;
        roomState.players.forEach(p => {
            p.progress = 0; p.wpm = 0; p.accuracy = 100; p.errors = 0; p.finished = false; p.finishTimeMs = 0;
        });
        initArenaForRace();
        runLocalCountdown(msg.countdownSec || 3);
    }

    if (msg.type === 'PROGRESS' && roomState && msg.playerId !== guest.playerId) {
        const p = roomState.players.find(x => x.playerId === msg.playerId);
        if (p) {
            p.progress = msg.progress;
            p.wpm = msg.wpm;
            p.accuracy = msg.accuracy;
            p.errors = msg.errors;
            p.finished = msg.finished;
            p.finishTimeMs = msg.finishTimeMs;
            p.lastSeen = Date.now();
            renderRaceTracks();
            if (raceFinished) renderResultsView();
            if (isHost && roomState.status === 'racing' && roomState.players.every(x => x.finished)) {
                roomState.status = 'finished';
                broadcastStateSync();
            }
        }
    }
}

function renderWaitingRoom() {
    if (!roomState) return;
    el.waitingRoomCode.textContent = roomState.code;
    const s = roomState.settings;
    el.waitingRoomMeta.innerHTML = `
        <span class="badge badge-cyan">${langLabel(s.lang)}</span>
        <span class="badge badge-purple">${modeLabel(s.mode)}</span>
        <span class="badge badge-amber">${s.difficulty === 'hard' ? 'Difficile' : 'Normale'}</span>
        <span class="badge badge-green">${roomState.players.length}/${s.maxPlayers} Giocatori</span>
      `;

    el.waitingPlayersList.innerHTML = '';
    roomState.players.forEach(p => {
        const card = document.createElement('div');
        card.className = `waiting-player ${p.ready ? 'ready' : ''}`;
        card.innerHTML = `
          <div class="avatar" style="background: ${p.color || '#00e5ff'};">${p.emoji || '🦊'}</div>
          <div>
            <div style="font-weight: 700; font-size: 0.9rem;">
              ${escapeHtml(p.name)} ${p.playerId === roomState.hostId ? '👑' : ''} ${p.playerId === guest.playerId ? '<span style="color: var(--neon-cyan); font-size:0.75rem;">(Tu)</span>' : ''}
            </div>
            <div style="font-size: 0.74rem; color: ${p.ready ? '#34d399' : '#94a3b8'};">${p.ready ? 'Pronto' : 'In attesa'}</div>
          </div>
        `;
        el.waitingPlayersList.appendChild(card);
    });

    const me = roomState.players.find(p => p.playerId === guest.playerId);
    el.btnToggleReady.textContent = me && me.ready ? '✅ Pronto' : '✋ Segna come Pronto';
    el.btnStartRace.classList.toggle('hidden', !isHost);

    el.waitingChatMessages.innerHTML = '';
    (roomState.chat || []).forEach(m => {
        const div = document.createElement('div');
        div.className = 'chat-msg';
        div.innerHTML = `<strong>${escapeHtml(m.author)}:</strong>${escapeHtml(m.text)}`;
        el.waitingChatMessages.appendChild(div);
    });
    el.waitingChatMessages.scrollTop = el.waitingChatMessages.scrollHeight;
}

el.btnCopyCode.addEventListener('click', () => {
    if (roomCode) copyTextToClipboard(roomCode, 'Codice stanza copiato!');
});

el.btnCopyInvite.addEventListener('click', () => {
    if (roomCode) {
        const url = `${window.location.origin}${window.location.pathname}?room=${roomCode}`;
        copyTextToClipboard(url, 'Link di invito copiato!');
    }
});

el.btnToggleReady.addEventListener('click', () => {
    if (!roomState) return;
    if (isHost) {
        const p = roomState.players.find(x => x.playerId === guest.playerId);
        if (p) p.ready = !p.ready;
        broadcastStateSync();
        renderWaitingRoom();
    } else {
        publishRoomMsg({ type: 'READY_TOGGLE', playerId: guest.playerId });
    }
});

el.waitingChatForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const text = el.waitingChatInput.value.trim();
    if (!text || !roomState) return;
    el.waitingChatInput.value = '';
    if (isHost) {
        roomState.chat = [...(roomState.chat || []).slice(-35), { author: guest.name, text }];
        broadcastStateSync();
        renderWaitingRoom();
    } else {
        publishRoomMsg({ type: 'CHAT', author: guest.name, text });
    }
});

el.btnStartRace.addEventListener('click', () => {
    if (!isHost || !roomState) return;
    const raceId = 'r-' + Date.now();
    const s = roomState.settings;
    const text = pickRaceText(s.lang, s.difficulty, s.mode);
    publishRoomMsg({
        type: 'RACE_START',
        raceId,
        text,
        settings: s,
        countdownSec: 3
    });
    // L'Host avvia anche localmente (in caso il broker non faccia echo immediato)
    handleMqttMessage({ type: 'RACE_START', raceId, text, settings: s, countdownSec: 3 });
});

el.btnLeaveWaiting.addEventListener('click', () => {
    publishRoomMsg({ type: 'LEAVE', playerId: guest.playerId });
    exitToHome();
});

window.addEventListener('beforeunload', () => {
    if (!isBotMode && roomCode) {
        publishRoomMsg({ type: 'LEAVE', playerId: guest.playerId });
    }
});

/* ==========================================================================
   8. MODALITÀ SFIDA BOT (SOLO / PRATICA)
   ========================================================================== */
el.botSetupForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const nick = el.nicknameInput.value.trim() || guest.name;
    guest.name = nick;
    saveGuestData();

    stopAllRoomActivity();
    isBotMode = true;
    isHost = true;
    const settings = {
        lang: el.botLangSelect.value,
        mode: el.botModeSelect.value,
        difficulty: el.botDiffSelect.value,
        botCount: parseInt(el.botCountSelect.value, 10)
    };

    const bots = [
        { playerId: 'bot-1', name: 'Bot Facile', emoji: '🐢', color: '#10b981', targetWpm: 35 },
        { playerId: 'bot-2', name: 'Bot Medio', emoji: '🦊', color: '#f59e0b', targetWpm: 65 },
        { playerId: 'bot-3', name: 'Bot Pro', emoji: '⚡', color: '#f43f5e', targetWpm: 95 }
    ].slice(0, settings.botCount).map(b => ({
        ...b, charsTyped: 0, progress: 0, wpm: 0, accuracy: 97 + Math.floor(Math.random() * 3), errors: 0, finished: false, finishTimeMs: 0
    }));

    roomState = {
        code: 'BOT',
        hostId: guest.playerId,
        settings,
        status: 'racing',
        text: pickRaceText(settings.lang, settings.difficulty, settings.mode),
        players: [makePlayerObj(), ...bots]
    };

    initArenaForRace();
    runLocalCountdown(3);
});

function startBotsSimulation() {
    if (botInterval) clearInterval(botInterval);
    botInterval = setInterval(() => {
        if (!raceActive || !isBotMode || !roomState) return;
        const elapsedMs = Date.now() - raceStartTime;
        const elapsedSec = elapsedMs / 1000;
        const textLen = raceText.length;

        roomState.players.forEach(p => {
            if (!p.playerId.startsWith('bot-') || p.finished) return;
            const cps = (p.targetWpm * 5) / 60;
            const jitter = 0.78 + Math.random() * 0.44;
            p.charsTyped = Math.min(textLen, (p.charsTyped || 0) + cps * 0.25 * jitter);
            p.progress = Math.min(100, Math.round((p.charsTyped / textLen) * 100));
            p.wpm = elapsedSec > 0.5 ? Math.round((p.charsTyped / 5) / (elapsedSec / 60)) : p.targetWpm;

            if (roomState.settings.mode === 'race' && p.charsTyped >= textLen) {
                p.finished = true;
                p.progress = 100;
                p.finishTimeMs = elapsedMs;
            }
        });
        renderRaceTracks();
    }, 250);
}

/* ==========================================================================
   9. ARENA DI TYPING & COUNTDOWN LOCALE (ZERO CLOCK DESYNC)
   ========================================================================== */
function initArenaForRace() {
    stopTypingTimers();
    showView('arena');

    raceText = roomState.text;
    typedChars = [];
    totalKeystrokes = 0;
    totalErrors = 0;
    currentCombo = 0;
    raceActive = false;
    raceFinished = false;
    wpmTimeline = [];

    const s = roomState.settings;
    el.arenaBadges.innerHTML = `
        <span class="badge badge-cyan">${langLabel(s.lang)}</span>
        <span class="badge badge-purple">${modeLabel(s.mode)}</span>
        <span class="badge badge-amber">${s.difficulty === 'hard' ? 'Difficile' : 'Normale'}</span>
        ${!isBotMode ? `<span class="badge badge-green">Stanza #${roomState.code}</span>` : ''}
      `;

    el.liveWpm.textContent = '0';
    el.liveAcc.textContent = '100%';
    el.liveErrors.textContent = '0';
    el.liveCombo.textContent = '0';
    el.liveTimerLbl.textContent = s.mode === 'race' ? 'Tempo' : 'Rimanente';
    el.liveTimer.textContent = s.mode === 'time30' ? '30.0s' : s.mode === 'time60' ? '60.0s' : '0.0s';

    renderTypingText();
    renderRaceTracks();
}

function runLocalCountdown(seconds = 3) {
    if (countdownInterval) clearInterval(countdownInterval);
    el.countdownOverlay.classList.remove('hidden');
    let count = seconds;
    el.countdownNumber.textContent = count;
    playSound('beep');

    countdownInterval = setInterval(() => {
        count--;
        if (count > 0) {
            el.countdownNumber.textContent = count;
            playSound('beep');
        } else if (count === 0) {
            el.countdownNumber.textContent = 'VIA!';
            playSound('go');
        } else {
            clearInterval(countdownInterval);
            countdownInterval = null;
            el.countdownOverlay.classList.add('hidden');
            beginTypingSession();
            if (isBotMode) startBotsSimulation();
        }
    }, 900);
}

function beginTypingSession() {
    if (raceActive) return;
    raceActive = true;
    raceStartTime = Date.now();
    el.focusOverlay.classList.add('hidden');
    el.hiddenTypingInput.value = '';
    el.hiddenTypingInput.focus();

    const timeLimit = roomState.settings.mode === 'time30' ? 30 : (roomState.settings.mode === 'time60' ? 60 : 0);

    timerInterval = setInterval(() => {
        if (!raceActive) return;
        const elapsed = (Date.now() - raceStartTime) / 1000;
        const wpm = computeNetWpm(elapsed);

        el.liveWpm.textContent = wpm;
        if (Math.floor(elapsed) > wpmTimeline.length) {
            wpmTimeline.push({ t: Math.floor(elapsed), wpm });
        }

        if (timeLimit > 0) {
            const rem = Math.max(0, timeLimit - elapsed);
            el.liveTimer.textContent = rem.toFixed(1) + 's';
            if (rem <= 0) finishMyRace(true);
        } else {
            el.liveTimer.textContent = elapsed.toFixed(1) + 's';
        }
    }, 150);
}

function renderTypingText() {
    el.typingTextInner.innerHTML = '';
    const frag = document.createDocumentFragment();
    for (let i = 0; i < raceText.length; i++) {
        const span = document.createElement('span');
        span.className = 'char' + (i === 0 ? ' current' : '');
        span.textContent = raceText[i];
        frag.appendChild(span);
    }
    el.typingTextInner.appendChild(frag);
    el.typingTextInner.style.transform = 'translateY(0px)';
}

function updateTypingVisuals() {
    const spans = el.typingTextInner.children;
    const idx = typedChars.length;

    for (let i = Math.max(0, idx - 2); i <= Math.min(spans.length - 1, idx + 2); i++) {
        const s = spans[i];
        s.className = 'char';
        if (i < idx) s.classList.add(typedChars[i] ? 'correct' : 'incorrect');
        else if (i === idx) s.classList.add('current');
    }

    if (spans[idx]) {
        const scrollY = Math.max(0, spans[idx].offsetTop - 42);
        el.typingTextInner.style.transform = `translateY(-${scrollY}px)`;
    }
}

function computeNetWpm(elapsedSec) {
    if (elapsedSec < 0.4) return 0;
    const correctCount = typedChars.filter(Boolean).length;
    return Math.max(0, Math.round((correctCount / 5) / (elapsedSec / 60)));
}

function computeAccuracy() {
    if (totalKeystrokes === 0) return 100;
    return Math.max(0, Math.round(((totalKeystrokes - totalErrors) / totalKeystrokes) * 100));
}

function handleCharInput(char) {
    if (!raceActive || raceFinished) return;
    const idx = typedChars.length;
    if (idx >= raceText.length) return;

    const expected = raceText[idx];
    const tolerate = el.chkTolerateAccents.checked;
    const isCorrect = normalizeChar(char, tolerate) === normalizeChar(expected, tolerate);

    totalKeystrokes++;
    typedChars.push(isCorrect);

    if (isCorrect) {
        currentCombo++;
        playSound('key');
    } else {
        totalErrors++;
        currentCombo = 0;
        playSound('error');
        el.typingCard.classList.remove('shake');
        void el.typingCard.offsetWidth;
        el.typingCard.classList.add('shake');
    }

    updateTypingVisuals();
    updateLiveMetricsAndPublish(false);

    if (typedChars.length >= raceText.length) {
        finishMyRace(true);
    }
}

function handleBackspace() {
    if (!raceActive || raceFinished || typedChars.length === 0) return;
    typedChars.pop();
    updateTypingVisuals();
    updateLiveMetricsAndPublish(false);
}

function updateLiveMetricsAndPublish(forcePublish) {
    const elapsedMs = Date.now() - raceStartTime;
    const elapsedSec = elapsedMs / 1000;
    const wpm = computeNetWpm(elapsedSec);
    const accuracy = computeAccuracy();
    const progress = Math.min(100, Math.round((typedChars.length / raceText.length) * 100));

    el.liveWpm.textContent = wpm;
    el.liveAcc.textContent = accuracy + '%';
    el.liveErrors.textContent = totalErrors;
    el.liveCombo.textContent = currentCombo;

    const me = roomState.players.find(p => p.playerId === guest.playerId);
    if (me) {
        me.progress = progress;
        me.wpm = wpm;
        me.accuracy = accuracy;
        me.errors = totalErrors;
    }
    renderRaceTracks();

    // Pubblica PROGRESS ogni ~200ms
    if (!isBotMode && (forcePublish || Date.now() - lastProgressPublish > 200)) {
        lastProgressPublish = Date.now();
        publishRoomMsg({
            type: 'PROGRESS',
            playerId: guest.playerId,
            progress,
            wpm,
            accuracy,
            errors: totalErrors,
            finished: false,
            finishTimeMs: 0
        });
    }
}

function finishMyRace(triggeredByMe) {
    if (raceFinished) return;
    raceFinished = true;
    raceActive = false;
    stopTypingTimers();

    const elapsedMs = Math.max(500, Date.now() - raceStartTime);
    const elapsedSec = elapsedMs / 1000;
    const wpm = computeNetWpm(elapsedSec);
    const accuracy = computeAccuracy();
    const progress = Math.min(100, Math.round((typedChars.length / raceText.length) * 100));
    wpmTimeline.push({ t: Math.ceil(elapsedSec), wpm });

    const me = roomState.players.find(p => p.playerId === guest.playerId);
    if (me) {
        me.progress = progress;
        me.wpm = wpm;
        me.accuracy = accuracy;
        me.errors = totalErrors;
        me.finished = true;
        me.finishTimeMs = elapsedMs;
    }

    playSound('win');

    if (!isBotMode && triggeredByMe) {
        publishRoomMsg({
            type: 'PROGRESS',
            playerId: guest.playerId,
            progress,
            wpm,
            accuracy,
            errors: totalErrors,
            finished: true,
            finishTimeMs: elapsedMs
        });
    }

    const sorted = sortPlayersForResults(roomState.players);
    const iWon = sorted[0] && sorted[0].playerId === guest.playerId;
    recordLocalStats(wpm, accuracy, iWon);

    if (isHost && !isBotMode && roomState.players.every(p => p.finished)) {
        roomState.status = 'finished';
        broadcastStateSync();
    }

    showView('results');
    renderResultsView();
}

function renderRaceTracks() {
    if (!roomState) return;
    el.raceTracks.innerHTML = '';
    roomState.players.forEach(p => {
        const isMe = p.playerId === guest.playerId;
        const row = document.createElement('div');
        row.className = `racer-row ${isMe ? 'is-me' : ''}`;
        row.innerHTML = `
          <div class="racer-info">
            <div class="avatar" style="width: 28px; height: 28px; font-size: 0.9rem; background: ${p.color || '#00e5ff'};">${p.emoji || '🦊'}</div>
            <div class="racer-name">${escapeHtml(p.name)}${isMe ? ' (Tu)' : ''}</div>
          </div>
          <div class="track-lane">
            <div class="track-fill" style="width: ${p.progress || 0}%;"></div>
            <div class="racer-car" style="left: ${p.progress || 0}%;">${p.finished ? '🏁' : (isMe ? '🚀' : '🏎️')}</div>
          </div>
          <div class="racer-wpm">${p.wpm || 0} WPM</div>
        `;
        el.raceTracks.appendChild(row);
    });
}

// Input tastiera & focus
el.typingCard.addEventListener('click', () => {
    if (raceActive) {
        el.hiddenTypingInput.focus();
        el.focusOverlay.classList.add('hidden');
    }
});

el.hiddenTypingInput.addEventListener('blur', () => {
    if (raceActive && !raceFinished) el.focusOverlay.classList.remove('hidden');
});

el.hiddenTypingInput.addEventListener('keydown', (e) => {
    if (!raceActive || raceFinished) return;
    if (e.key === 'Backspace') {
        e.preventDefault();
        handleBackspace();
    }
});

el.hiddenTypingInput.addEventListener('input', () => {
    if (!raceActive || raceFinished) {
        el.hiddenTypingInput.value = '';
        return;
    }
    const val = el.hiddenTypingInput.value;
    for (const ch of val) handleCharInput(ch);
    el.hiddenTypingInput.value = '';
});

/* ==========================================================================
   10. RISULTATI, PODIO & GRAFICO CANVAS WPM
   ========================================================================== */
function sortPlayersForResults(players) {
    return [...players].sort((a, b) => {
        if (roomState.settings.mode === 'race' && b.progress !== a.progress) {
            return (b.progress || 0) - (a.progress || 0);
        }
        return (b.wpm || 0) - (a.wpm || 0);
    });
}

function renderResultsView() {
    if (!roomState) return;
    const sorted = sortPlayersForResults(roomState.players);

    el.podiumContainer.innerHTML = '';
    const order = sorted.length >= 3 ? [1, 0, 2] : sorted.map((_, i) => i);
    order.forEach(idx => {
        const p = sorted[idx];
        if (!p) return;
        const slot = document.createElement('div');
        const cls = idx === 0 ? 'first' : idx === 1 ? 'second' : 'third';
        const medal = idx === 0 ? '🥇' : idx === 1 ? '🥈' : '🥉';
        slot.className = `podium-slot ${cls}`;
        slot.innerHTML = `
          <div style="font-size: 1.8rem;">${medal}</div>
          <div style="font-weight: 800; font-size: 0.98rem;">${p.emoji || '🦊'} ${escapeHtml(p.name)}</div>
          <div style="font-family: 'JetBrains Mono', monospace; font-size: 1.3rem; font-weight: 800; color: var(--neon-cyan);">${p.wpm} WPM</div>
          <div style="font-size: 0.78rem; color: var(--text-secondary);">Precisione ${p.accuracy}%</div>
        `;
        el.podiumContainer.appendChild(slot);
    });

    el.resultsTableBody.innerHTML = '';
    sorted.forEach((p, idx) => {
        const tr = document.createElement('tr');
        tr.innerHTML = `
          <td><strong>#${idx + 1}</strong></td>
          <td>${p.emoji || '🦊'} ${escapeHtml(p.name)} ${p.playerId === guest.playerId ? '<span class="badge badge-cyan">Tu</span>' : ''}</td>
          <td style="font-family: 'JetBrains Mono', monospace; font-weight: 700; color: var(--neon-cyan);">${p.wpm} WPM</td>
          <td>${p.accuracy}%</td>
          <td style="color: var(--neon-pink);">${p.errors || 0}</td>
          <td>${p.finishTimeMs ? (p.finishTimeMs / 1000).toFixed(1) + 's' : (p.progress || 0) + '%'}</td>
        `;
        el.resultsTableBody.appendChild(tr);
    });

    drawWpmChart();
}

function drawWpmChart() {
    const canvas = el.wpmChartCanvas;
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const W = Math.max(300, rect.width);
    const H = 190;
    canvas.width = W * dpr;
    canvas.height = H * dpr;
    const ctx = canvas.getContext('2d');
    ctx.scale(dpr, dpr);

    const pad = { top: 20, right: 20, bottom: 28, left: 42 };
    ctx.clearRect(0, 0, W, H);

    const pts = wpmTimeline.length >= 2
        ? wpmTimeline
        : [{ t: 0, wpm: 0 }, { t: 1, wpm: parseInt(el.liveWpm.textContent, 10) || 0 }];
    const maxWpm = Math.max(40, ...pts.map(p => p.wpm)) * 1.15;
    const maxT = Math.max(1, pts[pts.length - 1].t);

    ctx.strokeStyle = '#24304d';
    ctx.lineWidth = 1;
    ctx.fillStyle = '#94a3b8';
    ctx.font = '11px JetBrains Mono, monospace';
    for (let i = 0; i <= 4; i++) {
        const y = pad.top + ((H - pad.top - pad.bottom) * i) / 4;
        const val = Math.round(maxWpm * (1 - i / 4));
        ctx.beginPath();
        ctx.moveTo(pad.left, y);
        ctx.lineTo(W - pad.right, y);
        ctx.stroke();
        ctx.fillText(val, 6, y + 4);
    }

    const grad = ctx.createLinearGradient(0, pad.top, 0, H - pad.bottom);
    grad.addColorStop(0, 'rgba(0, 229, 255, 0.35)');
    grad.addColorStop(1, 'rgba(0, 229, 255, 0.0)');

    ctx.beginPath();
    pts.forEach((p, idx) => {
        const x = pad.left + (p.t / maxT) * (W - pad.left - pad.right);
        const y = H - pad.bottom - (p.wpm / maxWpm) * (H - pad.top - pad.bottom);
        if (idx === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
    });

    ctx.strokeStyle = '#00e5ff';
    ctx.lineWidth = 3;
    ctx.stroke();

    const lastX = pad.left + (W - pad.left - pad.right);
    ctx.lineTo(lastX, H - pad.bottom);
    ctx.lineTo(pad.left, H - pad.bottom);
    ctx.closePath();
    ctx.fillStyle = grad;
    ctx.fill();
}

el.btnRematch.addEventListener('click', () => {
    if (isBotMode) {
        el.botSetupForm.dispatchEvent(new Event('submit'));
        return;
    }
    if (!roomState) return;
    if (isHost) {
        roomState.status = 'waiting';
        roomState.players.forEach(p => {
            p.progress = 0; p.wpm = 0; p.accuracy = 100; p.errors = 0; p.finished = false; p.finishTimeMs = 0;
            p.ready = p.playerId === roomState.hostId;
        });
        broadcastStateSync();
        showView('waiting');
        renderWaitingRoom();
    } else {
        showToast('Attendi che l\'Host riporti la stanza in sala d\'attesa.', 'info');
    }
});

function stopTypingTimers() {
    if (timerInterval) { clearInterval(timerInterval); timerInterval = null; }
    if (countdownInterval) { clearInterval(countdownInterval); countdownInterval = null; }
    if (botInterval) { clearInterval(botInterval); botInterval = null; }
    el.countdownOverlay.classList.add('hidden');
}

function stopAllRoomActivity() {
    stopTypingTimers();
    if (joinRetryTimer) { clearInterval(joinRetryTimer); joinRetryTimer = null; }
    if (pingInterval) { clearInterval(pingInterval); pingInterval = null; }
    if (hostCleanupInterval) { clearInterval(hostCleanupInterval); hostCleanupInterval = null; }
    if (activeTopic && mqttClient && mqttConnected) {
        try { mqttClient.unsubscribe(activeTopic); } catch (_) { }
    }
    activeTopic = null;
    roomCode = null;
    roomState = null;
    currentRaceId = null;
    isHost = false;
    isBotMode = false;
    raceActive = false;
    raceFinished = false;
}

function exitToHome() {
    if (!isBotMode && roomCode) {
        publishRoomMsg({ type: 'LEAVE', playerId: guest.playerId });
    }
    stopAllRoomActivity();
    showView('home');
}

el.btnExitArena.addEventListener('click', exitToHome);
el.btnResultsHome.addEventListener('click', exitToHome);

/* ==========================================================================
   11. BOOTSTRAP INIZIALE + AUTO-PRECOMPILAZIONE ?room=CODICE
   ========================================================================== */
initAvatarPicker();
updateGuestUI();
connectMqtt(0);

const urlParams = new URLSearchParams(window.location.search);
const inviteCode = urlParams.get('room');
if (inviteCode) {
    el.joinCodeInput.value = inviteCode.toUpperCase().trim().slice(0, 6);
    showToast(`Codice stanza #${el.joinCodeInput.value} precompilato! Clicca "Entra".`, 'info');
}