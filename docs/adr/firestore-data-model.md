# ADR Encoder Firestore Data Model

## Purpose and Scope

This document records the public client-side Firebase structure used by ADR Encoder so
the athletics pipeline can transform authenticated Firestore exports reproducibly. It is
not an access guide, bypass guide, or security assessment.

All data access still requires a valid Firebase user account, email/password
authentication, and the project's Firestore security rules. Firebase Web API keys and
project identifiers are client configuration values, not admin credentials or service
account secrets. Keep operational credentials in local environment variables such as
`ADR_USER` and `ADR_PASSWORD`; never commit them.

The goal here is schema compatibility: mapping ADR's persisted training, progress, and
profile documents into the ETL's bronze, silver, and gold tables.

## Overview

The app (`com.adr_encoder.adrencoder`, version 6.0.5) is an **Apache Cordova hybrid Android app** (Android SDK 24–35). The UI is entirely HTML/JS running in a WebView. All backend communication goes through the **Firebase JS SDK** using two services: **Firebase Authentication** and **Cloud Firestore**.

There is no custom REST API — every "API call" is a Firebase SDK operation.

---

## Firebase Configuration

```js
{
  projectId:         "adr-encoder",
  authDomain:        "adr-encoder.firebaseapp.com",
  databaseURL:       "https://adr-encoder-default-rtdb.europe-west1.firebasedatabase.app",
  storageBucket:     "adr-encoder.appspot.com",
  appId:             "1:8735441623:web:d8d89dc431e0bd3c2ca692",
  messagingSenderId: "8735441623",
  measurementId:     "G-0HH3MXCQZ6"
}
```

**Region:** Europe West 1.
The Realtime Database URL is present in config but the app code only uses **Firestore** (`firebase.firestore()`), not Realtime Database.

---

## Authentication Operations

All operations use `firebase.auth()` (Firebase Authentication).

| Action | SDK Call | File |
|---|---|---|
| Login | `auth.signInWithEmailAndPassword(email, password)` | `login.js` |
| Register | `auth.createUserWithEmailAndPassword(email, password)` | `registro.js` |
| Send email verification | `auth.currentUser.sendEmailVerification()` | `registro.js` |
| Resend email verification | `currentElement.user.sendEmailVerification()` | `login.js` |
| Password reset | `firebase.auth().sendPasswordResetEmail(email)` | `contrasena.js` |
| Logout | `firebase.auth().signOut()` | `app.js` |
| Auth state listener | `auth.onAuthStateChanged(user => {...})` | `firebase.js` |

**Email verification is enforced:** users who haven't verified their email are immediately signed out after login. The app redirects to the login page and shows a verification warning.

---

## Firestore Data Model

The root of every user's data is a **collection keyed by their Firebase Auth UID**. There is no shared "users" collection — each user's UID is the collection name.

```
Firestore root
└── {currentUser.uid}/               ← top-level collection (one per user)
    ├── registro                     ← user account data (fixed doc ID)
    ├── encoder_personal_{base64}    ← personal athlete (created at registration)
    └── {nombre}_{random}            ← additional athletes (created in "Usuarios")
        ├── entrenamientos/          ← subcollection: training sessions
        ├── progresos/               ← subcollection: exercise progress (1RM tracking)
        └── perfiles/                ← subcollection: load-velocity profiles
```

### Document: `registro`

Created on user registration.

```json
{
  "nombre":    "string (max 25 chars)",
  "apellidos": "string (max 25 chars)",
  "email":     "string",
  "maxMB":     "3"
}
```

### Document: athlete/user profile (top-level, non-`registro`)

```json
{
  "nombre":        "string",
  "apellidos":     "string",
  "observaciones": "string",
  "color":         "string (e.g. 'verde')"
}
```

---

## Firestore Read Operations

### 1. List all athletes for the logged-in user
**When:** user dropdown, `usuarios` page, `desplegableUsuarios()`
```js
db.collection(currentUser.uid).get()
// Returns all top-level docs; filters out "registro"
```

### 2. List training sessions for an athlete
**When:** `historico` page loads or user is switched
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('entrenamientos')
  .orderBy('createdAt', 'desc')
  .get()
```
Returns: `{ createdAt, nombre, dispositivo, data (JSON string), header }`

### 3. Get a specific training session's data
**When:** user taps a row in historico list
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('entrenamientos')
  .doc(docId)
  .get()
// doc.data().data is a JSON string → JSON.parse() → 2D array for DataTable
```
Result is cached in `entrenamientosCache[userId_baseDocId_docId]`.

### 4. List progress records for an athlete
**When:** `progreso` page loads or user is switched
```js
db.collection(userId)
  .doc(usuarioFiltro)
  .collection('progresos')
  .orderBy('fecha', 'asc')
  .get()
```
Returns one document per exercise with its best 1RM and evolution history.

### 5. List velocity profiles for an athlete
**When:** `perfiles` page loads or user is switched
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('perfiles')
  .get()
```

### 6. Get a specific velocity profile
**When:** user taps a row in the profiles list
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('perfiles')
  .doc(docId)
  .get()
```
Returns regression coefficients (`a`, `b`, `nuevoa`, `nuevob`, `r2`) and raw data JSON.
Result is cached in `perfilesCache[docId]`.

---

## Firestore Write Operations

### 1. Create user account data (registration)
Two sequential `.set()` calls in `registro.js`:

```js
// Step 1: registro doc
db.collection(uid).doc('registro').set({
  nombre, apellidos, email, maxMB: "3"
})

// Step 2: personal athlete profile
db.collection(uid).doc('encoder_personal_' + idBase64).set({
  nombre: "Personal",
  apellidos: lastName,
  observaciones: "Cuenta personal",
  color: "verde"
})
```

The `idBase64` is a hex encoding of `"encoder_personal_|firstName|lastName|email|randomNumber"`.

### 2. Add a new athlete
From `usuarios.js`:
```js
db.collection(currentUser.uid)
  .doc(nombre.replace(/[^a-zA-Z...]/g, '_') + "_" + cadenaUnicausuario)
  .set({ nombre, apellidos, observaciones, color })
```

The doc ID is: `sanitized_name_<timestamp_base36><random_base36>`.

### 3. Save an encoder training session
From `entrenar.js`, triggered when the user taps "Guardar" in the training screen:

```js
db.collection(userId)
  .doc(idUsuario)
  .collection('entrenamientos')
  .doc(docId)
  .set({
    createdAt: firebase.firestore.FieldValue.serverTimestamp(),
    header:    headers,         // column headers array
    data:      jsonData,        // JSON.stringify(2D array of rows)
    dispositivo: dispositivo,   // "encoder"
    nombre:    nombre           // training session name
  })
```

Doc ID format: `<cleanName>_<timestamp_base36><random_base36>`

**Encoder row columns (by index):**

| Index | Field |
|---|---|
| 0 | Rep |
| 1 | Serie |
| 2 | Vm (mean velocity, m/s) |
| 3 | Vmp (mean propulsive velocity, m/s) |
| 4 | Vmax (max velocity, m/s) |
| 5 | ROM |
| 6 | 1RM (kg) |
| 7 | Potencia (W) |
| 8 | Carga (kg) |
| 9 | Ejercicio (exercise name) |
| 10 | Fatiga |
| 11 | %1RM |
| 12 | idEjercicioUnico |
| 13 | *(internal)* |
| 14 | baseDocId (athlete doc ID) |

### 4. Save a jumping training session
From `entrenarjumping.js`, same structure:

```js
db.collection(idUsuarioLogado)
  .doc(idUsuarioSeleccionado)
  .collection('entrenamientos')
  .doc(docId)
  .set({
    createdAt: firebase.firestore.FieldValue.serverTimestamp(),
    header, data: jsonData, dispositivo: "jumping", nombre: nombreSaltos
  })
```

**Jumping row columns (by index):**

| Index | Field |
|---|---|
| 0 | Index |
| 1 | Salto (jump type) |
| 2 | Tiempo de vuelo (ms) |
| 3 | Altura (cm) |
| 4 | Tiempo de contacto (ms) |
| 5 | RSI (mm/s) |
| 6 | Cajón (box height, cm) |
| 7 | Carga (kg) |
| 8 | Ejercicio (exercise name) |
| 9 | idEjercicioUnico |
| 10 | *(internal)* |
| 11 | idUsuarioSeleccionado (athlete doc ID) |

### 5. Update / create exercise progress (1RM tracking)
Runs automatically after saving a training session. For each unique exercise in the session, takes the row with the maximum 1RM (encoder) or maximum Altura (jumping):

```js
const idejercicioRef = db
  .collection(userId).doc(idUsuario).collection('progresos').doc(idEjercicioUnico)

// Read first to check if doc exists
idejercicioRef.get().then(doc => {
  if (doc.exists) {
    // Overwrite (not update) — always replaces with latest best
    idejercicioRef.set({
      fila:            data.fila,       // full row array
      valor1RM:        data.valor1RM,   // new best value
      antiguoValor1RM: valorActual1RM,  // previous best
      evolucion1RM:    "...,newValue",  // comma-separated history (max 40 values)
      fecha:           serverTimestamp,
      dispositivo:     dispositivo      // only set for jumping
    })
  } else {
    idejercicioRef.set({
      fila, valor1RM, antiguoValor1RM: 0, evolucion1RM: valor1RM.toString(), fecha
    })
  }
})
```

Note: the doc ID is the `idEjercicioUnico` — a stable ID per exercise type. The progress is **always overwritten** (not conditionally, the code checks existence but then does `.set()` unconditionally regardless of whether the new value is better).

### 6. Save a load-velocity profile (test)
From `test.js`:

```js
db.collection(userId)
  .doc(baseDocId)
  .collection('perfiles')
  .doc(docId)
  .set({
    createdAt:   serverTimestamp,
    opciontest:  elijovp,         // 1=estimated, 2=known, 3=full test to 100%1RM
    valorvel:    valorVel,
    nombretest:  nombre,
    a:           atest,           // regression slope (load vs velocity)
    b:           btest,           // regression intercept
    nuevoa:      nuevoatest,      // slope for %1RM vs velocity
    nuevob:      nuevobtest,
    v100rm:      vpfinal,         // velocity at 100% 1RM
    r2:          r2,              // R² coefficient
    ejercicio:   ejerciciomarcadotexto,
    data:        jsonData         // JSON.stringify of test table rows
  })
```

---

## Firestore Delete Operations

### 1. Delete a training session
From `historico.js`:
```js
db.collection(currentUser.uid)
  .doc(baseDocId)
  .collection('entrenamientos')
  .doc(docId)
  .delete()
```

### 2. Delete a progress record
From `progreso.js`:
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('progresos')
  .doc(docId)
  .delete()
```

### 3. Delete a velocity profile
From `perfiles.js`:
```js
db.collection(userId)
  .doc(baseDocId)
  .collection('perfiles')
  .doc(docId)
  .delete()
```

### 4. Delete an athlete and all their data
From `usuarios.js` — cascading delete across all subcollections:
```js
// For each subcollection in ['entrenamientos', 'progresos', 'perfiles']:
//   batch delete all documents in subcollection
// Then delete the top-level athlete document
docRef.collection(name).get()
  → batch.delete(each doc)
  → batch.commit()
  → docRef.delete()
```

---

## Summary of Firestore Collection Paths

| Path | Purpose |
|---|---|
| `{uid}/` | User's root collection |
| `{uid}/registro` | Auth user profile (nombre, apellidos, email, maxMB) |
| `{uid}/{athleteDocId}` | Athlete profile (nombre, apellidos, observaciones, color) |
| `{uid}/{athleteDocId}/entrenamientos/{sessionDocId}` | Training session (raw data JSON) |
| `{uid}/{athleteDocId}/progresos/{exerciseId}` | Best performance per exercise + history |
| `{uid}/{athleteDocId}/perfiles/{profileDocId}` | Load-velocity regression profile |

---

## Pipeline Processing (athletics-pipeline)

The `entrenamientos` Firestore collection is read once per pipeline run and split into **two separate medallion stacks** based on the `dispositivo` field. This avoids a wide NULL-filled table and keeps each schema clean.

| Pipeline collection key | Filter | Silver table | Gold table |
|---|---|---|---|
| `encoder_sessions` | `dispositivo = 'encoder'` | `silver.adr_encoder_sessions` | `gold.adr_encoder_sessions` |
| `jumping_sessions` | `dispositivo = 'jumping'` | `silver.adr_jumping_sessions` | `gold.adr_jumping_sessions` |

### Encoder column mapping (Silver)

| Index | Pipeline column | Type |
|---|---|---|
| 0 | `rep` | integer |
| 1 | `set_number` | integer |
| 2 | `vm` | double |
| 3 | `vmp` | double |
| 4 | `vmax` | double |
| 5 | `rom` | double |
| 6 | `one_rm` | double |
| 7 | `power` | double |
| 8 | `load` | double |
| 9 | `exercise` | string |
| 10 | `fatigue` | double |
| 11 | `pct_1rm` | double |
| 12 | `exercise_id` | string |

### Jumping column mapping (Silver)

| Index | Pipeline column | Type |
|---|---|---|
| 0 | `index` | integer |
| 1 | `jump_type` | string |
| 2 | `flight_time_ms` | double |
| 3 | `height_cm` | double |
| 4 | `contact_time_ms` | double |
| 5 | `rsi` | double |
| 6 | `box_height_cm` | double |
| 7 | `load` | double |
| 8 | `exercise` | string |
| 9 | `exercise_id` | string |

Configuration source: `src/orchestration/adr_queries.py` (`ENCODER_SESSIONS_QUERY`, `JUMPING_SESSIONS_QUERY`).

---

## Device & Platform Notes

- **Android permissions required:** INTERNET, BLUETOOTH, BLUETOOTH_ADMIN, BLUETOOTH_SCAN, BLUETOOTH_CONNECT, ACCESS_COARSE_LOCATION (≤API28), ACCESS_FINE_LOCATION (≤API30), ACCESS_NETWORK_STATE, WRITE_EXTERNAL_STORAGE.
- **Bluetooth:** The app connects to a physical encoder/jumping device via BLE (using `cordova-plugin-ble-central`). Training data originates from Bluetooth measurements — Firestore is the persistence layer, not the data source.
- **Offline support:** Firestore SDK is used with implicit offline caching. Writes to `usuarios` explicitly note "funciona tanto offline como online".
- **Two device types:** `encoder` (velocity-based resistance training encoder) and `jumping` (jump measurement mat). The `dispositivo` field on training and progress documents distinguishes them.
- **Multi-language:** The app supports es, en, fr, it, pt, ro, de, cn via JSON translation files.
