package com.alawni.voice.speech

import com.alawni.voice.models.ModelCatalogRepository
import com.alawni.voice.models.SpeechModelSpec
import com.alawni.voice.models.SupportedLanguage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

class SpeechEngineManager(
  private val catalogRepository: ModelCatalogRepository,
  private val backend: RecognizerBackend = SherpaRecognizerBackend(),
  private val audioRecorder: AudioRecorderManager = AudioRecorderManager(),
  private val inferenceDispatcher: CoroutineDispatcher = Dispatchers.Default,
) {
  private val scope = CoroutineScope(SupervisorJob() + inferenceDispatcher)
  private val engineMutex = Mutex()
  private val stabilizer = TranscriptStabilizer()
  private val verifiedInSession = ConcurrentHashMap.newKeySet<String>()

  @Volatile
  private var recordingJob: Job? = null
  private var sessionStartTimeMs: Long = 0L
  private var accumulatedDurationMs: Long = 0L
  private val hasSessionStarted = AtomicBoolean(false)

  private val _micStatus = MutableStateFlow(MicStatus.READY)
  val micStatus: StateFlow<MicStatus> = _micStatus.asStateFlow()

  private val _engineLoadState = MutableStateFlow(EngineLoadState.UNLOADED)
  val engineLoadState: StateFlow<EngineLoadState> = _engineLoadState.asStateFlow()

  private val _activeModel = MutableStateFlow<SpeechModelSpec?>(null)
  val activeModel: StateFlow<SpeechModelSpec?> = _activeModel.asStateFlow()

  private val _activeLanguage = MutableStateFlow(SupportedLanguage.ARABIC)
  val activeLanguage: StateFlow<SupportedLanguage> = _activeLanguage.asStateFlow()

  private val _transcript = MutableStateFlow(TranscriptSnapshot())
  val transcript: StateFlow<TranscriptSnapshot> = _transcript.asStateFlow()

  private val _audioLevel = MutableStateFlow(0f)
  val audioLevel: StateFlow<Float> = _audioLevel.asStateFlow()

  private val _errorMessage = MutableStateFlow<String?>(null)
  val errorMessage: StateFlow<String?> = _errorMessage.asStateFlow()

  fun invalidateVerifiedCache(modelId: String? = null) {
    if (modelId == null) {
      verifiedInSession.clear()
    } else {
      verifiedInSession.remove(modelId)
    }
  }

  /**
   * Loads and verifies a downloaded model completely offline on a background dispatcher.
   * Reuses the already loaded model if unchanged, and skips redundant SHA-256 passes
   * on models already verified during this session for fast Eco Mode reloads.
   */
  suspend fun loadModel(
    modelId: String,
    language: SupportedLanguage,
    numThreads: Int = 2,
  ): Result<SpeechModelSpec> = withContext(inferenceDispatcher) {
    recordingJob?.cancelAndJoin()
    recordingJob = null

    engineMutex.withLock {
      val catalog = catalogRepository.loadCatalog()
      val spec = catalog.models.firstOrNull { it.id == modelId }
        ?: return@withLock Result.failure(IllegalArgumentException("النموذج غير موجود في الكتالوج: $modelId"))

      if (!spec.supports(language.code)) {
        return@withLock Result.failure(
          IllegalArgumentException("النموذج ${spec.name} لا يدعم اللغة ${language.displayNameAr}")
        )
      }

      if (backend.isLoaded &&
        backend.activeModelId == modelId &&
        backend.activeLanguageCode == language.code
      ) {
        _activeModel.value = spec
        _activeLanguage.value = language
        _engineLoadState.value = EngineLoadState.READY
        _errorMessage.value = null
        return@withLock Result.success(spec)
      }

      _engineLoadState.value = EngineLoadState.LOADING
      _errorMessage.value = null

      val shouldVerifyChecksums = !verifiedInSession.contains(modelId)
      val verified = catalogRepository.resolveAndVerifyModel(
        spec = spec,
        vadSpec = catalog.vadDependency,
        verifyChecksums = shouldVerifyChecksums,
      )
      if (verified.isFailure) {
        verifiedInSession.remove(modelId)
        val reason = verified.exceptionOrNull()?.message ?: "فشل التحقق من سلامة ملفات النموذج"
        _engineLoadState.value = EngineLoadState.ERROR
        _errorMessage.value = reason
        return@withLock Result.failure(IllegalStateException(reason))
      }

      verifiedInSession.add(modelId)

      try {
        backend.load(verified.getOrThrow(), language, numThreads)
        _activeModel.value = spec
        _activeLanguage.value = language
        _engineLoadState.value = EngineLoadState.READY
        if (_micStatus.value == MicStatus.ERROR) {
          _micStatus.value = MicStatus.READY
        }
        Result.success(spec)
      } catch (e: Exception) {
        _engineLoadState.value = EngineLoadState.ERROR
        _errorMessage.value = "تعذر تحميل محرك Sherpa-ONNX: ${e.message}"
        Result.failure(e)
      }
    }
  }

  /**
   * Starts or resumes live microphone dictation. Never triggers network requests.
   */
  fun startListening(
    onLiveUpdate: ((TranscriptSnapshot) -> Unit)? = null,
    onAutoStopped: ((SpeechSessionResult?) -> Unit)? = null,
  ) {
    if (!backend.isLoaded) {
      _micStatus.value = MicStatus.ERROR
      _errorMessage.value = "يرجى تنزيل وتفعيل حزمة التعرف على الصوت أولاً"
      onAutoStopped?.invoke(null)
      return
    }
    if (recordingJob?.isActive == true) return

    _errorMessage.value = null
    _micStatus.value = MicStatus.LISTENING
    sessionStartTimeMs = System.currentTimeMillis()
    hasSessionStarted.set(true)

    recordingJob = scope.launch {
      audioRecorder.captureLoop(
        onAudioFrame = { samples, rms ->
          _audioLevel.value = rms
          processPcmFrame(samples, AudioRecorderManager.SAMPLE_RATE, onLiveUpdate)
        },
        onError = { err ->
          _audioLevel.value = 0f
          _micStatus.value = MicStatus.ERROR
          _errorMessage.value = err.message ?: "حدث خطأ أثناء التسجيل الصوتي"
          onAutoStopped?.invoke(null)
        },
      )
    }
  }

  /**
   * Feeds a PCM frame directly into the loaded backend (also used by deterministic unit tests).
   */
  suspend fun processPcmFrame(
    samples: FloatArray,
    sampleRate: Int = AudioRecorderManager.SAMPLE_RATE,
    onLiveUpdate: ((TranscriptSnapshot) -> Unit)? = null,
  ) {
    val rawOutput = engineMutex.withLock {
      if (!backend.isLoaded) return@withLock null
      backend.feedPcmChunk(samples, sampleRate)
    } ?: return

    val updated = when {
      rawOutput.startsWith(SherpaRecognizerBackend.FINAL_PREFIX) -> {
        val text = rawOutput.removePrefix(SherpaRecognizerBackend.FINAL_PREFIX)
        stabilizer.commitSegment(text)
      }

      rawOutput.startsWith(SherpaRecognizerBackend.PARTIAL_PREFIX) -> {
        val text = rawOutput.removePrefix(SherpaRecognizerBackend.PARTIAL_PREFIX)
        stabilizer.updatePartial(text)
      }

      else -> stabilizer.updatePartial(rawOutput)
    }

    _transcript.value = updated
    onLiveUpdate?.invoke(updated)
  }

  /**
   * Pauses listening without discarding the current accumulated transcript, awaiting clean
   * AudioRecord teardown and flushing any buffered speech on the background inference dispatcher.
   */
  suspend fun pauseListening(): TranscriptSnapshot = withContext(inferenceDispatcher) {
    val activeJob = recordingJob
    recordingJob = null
    activeJob?.cancelAndJoin()
    _audioLevel.value = 0f

    if (hasSessionStarted.get() && sessionStartTimeMs > 0L) {
      accumulatedDurationMs += (System.currentTimeMillis() - sessionStartTimeMs).coerceAtLeast(0L)
      sessionStartTimeMs = 0L
    }

    _micStatus.value = MicStatus.PROCESSING
    val flushed = engineMutex.withLock {
      if (backend.isLoaded) backend.flushFinal() else null
    }
    val snap = if (!flushed.isNullOrBlank()) {
      stabilizer.commitSegment(flushed)
    } else {
      stabilizer.updatePartial("")
    }
    _transcript.value = snap
    _micStatus.value = if (backend.isLoaded) MicStatus.PAUSED else MicStatus.READY
    snap
  }

  /**
   * Stops listening completely, waits for AudioRecord teardown, flushes final speech,
   * and returns a [SpeechSessionResult] ready to be persisted in Room history if non-blank.
   */
  suspend fun stopListening(): SpeechSessionResult? = withContext(inferenceDispatcher) {
    val activeJob = recordingJob
    recordingJob = null
    activeJob?.cancelAndJoin()
    _audioLevel.value = 0f

    if (hasSessionStarted.get() && sessionStartTimeMs > 0L) {
      accumulatedDurationMs += (System.currentTimeMillis() - sessionStartTimeMs).coerceAtLeast(0L)
      sessionStartTimeMs = 0L
    }

    _micStatus.value = MicStatus.PROCESSING
    val activeModelName = _activeModel.value?.name
    val flushed = engineMutex.withLock {
      if (backend.isLoaded) backend.flushFinal() else null
    }
    val snap = if (!flushed.isNullOrBlank()) {
      stabilizer.commitSegment(flushed)
    } else {
      stabilizer.updatePartial("")
    }
    _transcript.value = snap
    _micStatus.value = MicStatus.READY

    val duration = accumulatedDurationMs
    accumulatedDurationMs = 0L
    hasSessionStarted.set(false)

    val finalText = snap.fullText.trim()
    val modelName = activeModelName ?: return@withContext null
    if (finalText.isBlank()) return@withContext null

    SpeechSessionResult(
      text = finalText,
      languageCode = _activeLanguage.value.code,
      durationMs = duration,
      modelName = modelName,
    )
  }

  fun updateManualText(text: String) {
    _transcript.value = stabilizer.setText(text)
  }

  fun clearTranscript() {
    if (engineMutex.tryLock()) {
      try {
        backend.resetSession()
      } finally {
        engineMutex.unlock()
      }
    }
    accumulatedDurationMs = 0L
    hasSessionStarted.set(false)
    _transcript.value = stabilizer.clear()
  }

  suspend fun unloadEngineAsync() {
    withContext(inferenceDispatcher + NonCancellable) {
      val activeJob = recordingJob
      recordingJob = null
      activeJob?.cancelAndJoin()
      _audioLevel.value = 0f
      engineMutex.withLock {
        backend.release()
      }
      _engineLoadState.value = EngineLoadState.UNLOADED
      _activeModel.value = null
      _micStatus.value = MicStatus.READY
    }
  }

  fun unloadEngine() {
    val activeJob = recordingJob
    recordingJob = null
    activeJob?.cancel()
    _audioLevel.value = 0f
    _engineLoadState.value = EngineLoadState.UNLOADED
    _activeModel.value = null
    _micStatus.value = MicStatus.READY
    scope.launch(NonCancellable) {
      activeJob?.join()
      engineMutex.withLock {
        backend.release()
      }
    }
  }
}
