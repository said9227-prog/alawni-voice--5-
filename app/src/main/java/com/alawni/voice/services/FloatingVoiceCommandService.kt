package com.alawni.voice.services

import android.Manifest
import android.animation.ObjectAnimator
import android.animation.PropertyValuesHolder
import android.animation.ValueAnimator
import android.annotation.SuppressLint
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.graphics.Color
import android.graphics.PixelFormat
import android.graphics.Typeface
import android.graphics.drawable.GradientDrawable
import android.os.Build
import android.os.IBinder
import android.provider.Settings
import android.text.TextUtils
import android.util.TypedValue
import android.view.Gravity
import android.view.HapticFeedbackConstants
import android.view.MotionEvent
import android.view.View
import android.view.WindowManager
import android.view.animation.DecelerateInterpolator
import android.widget.FrameLayout
import android.widget.ImageView
import android.widget.LinearLayout
import android.widget.TextView
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.alawni.voice.AlawniVoiceApplication
import com.alawni.voice.database.VoiceShortcutEntity
import com.alawni.voice.models.EngineType
import com.alawni.voice.models.ModelDownloadState
import com.alawni.voice.models.SpeechModelSpec
import com.alawni.voice.models.SupportedLanguage
import com.alawni.voice.shortcuts.VoiceCommandMatcher
import com.alawni.voice.speech.MicStatus
import com.example.MainActivity
import com.example.R
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.abs
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Eco on-demand floating voice command orb.
 * - Idle state: consumes 0% Mic, 0% AudioRecord CPU, and 0 MB ONNX RAM; snaps magnetically to
 *   the nearest screen edge and dims gently to stay unobtrusive.
 * - Active state (on tap): loads the lightweight English model, captures speech with live
 *   visual audio meter + transcript preview, launches the matched app, and immediately unloads
 *   the ONNX engine when Eco auto-release is enabled.
 */
class FloatingVoiceCommandService : Service() {

  private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)

  private lateinit var windowManager: WindowManager
  private var overlayRoot: LinearLayout? = null
  private var orbContainer: FrameLayout? = null
  private var orbIcon: ImageView? = null
  private var capsuleContainer: LinearLayout? = null
  private var statusDot: View? = null
  private var statusTitleView: TextView? = null
  private var liveTranscriptView: TextView? = null
  private var audioMeterTrack: FrameLayout? = null
  private var audioMeterFill: View? = null
  private var ecoHintView: TextView? = null
  private var dismissZoneContainer: LinearLayout? = null

  private var layoutParams: WindowManager.LayoutParams? = null
  private var pulseAnimator: ObjectAnimator? = null
  private var snapAnimator: ValueAnimator? = null

  private var isDockedRight: Boolean = false
  private var commandJob: Job? = null
  private var audioMeterJob: Job? = null
  private var hideCapsuleJob: Job? = null
  private var idleDimJob: Job? = null
  private var ecoIdleUnloadJob: Job? = null
  private val isPressHeld = AtomicBoolean(false)
  private val isRecordingActive = AtomicBoolean(false)
  @Volatile
  private var activeListeningDeferred: CompletableDeferred<Unit>? = null
  @Volatile
  private var lastLaunchedShortcut: VoiceShortcutEntity? = null
  private var lastObservedSpokenText = ""

  override fun onBind(intent: Intent?): IBinder? = null

  override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
    when (intent?.action) {
      ACTION_STOP -> {
        stopSelf()
        return START_NOT_STICKY
      }
      ACTION_START, null -> {
        if (!hasRequiredPermissions(this)) {
          stopSelf()
          return START_NOT_STICKY
        }
        createNotificationChannel()
        val notification = buildNotification(isActiveListening = false)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
          startForeground(
            NOTIFICATION_ID,
            notification,
            ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE,
          )
        } else {
          startForeground(NOTIFICATION_ID, notification)
        }
        ensureOverlayAttached()
        _isRunning.value = true
        scheduleIdleDim()
      }
    }
    return START_STICKY
  }

  override fun onDestroy() {
    _isRunning.value = false
    commandJob?.cancel()
    audioMeterJob?.cancel()
    hideCapsuleJob?.cancel()
    idleDimJob?.cancel()
    ecoIdleUnloadJob?.cancel()
    pulseAnimator?.cancel()
    snapAnimator?.cancel()
    hideDismissZone()
    overlayRoot?.let { view ->
      runCatching { windowManager.removeView(view) }
    }
    overlayRoot = null
    serviceScope.cancel()
    super.onDestroy()
  }

  @SuppressLint("ClickableViewAccessibility")
  private fun ensureOverlayAttached() {
    if (overlayRoot != null) return
    windowManager = getSystemService(WINDOW_SERVICE) as WindowManager

    val dm = resources.displayMetrics
    val orbSizePx = dpToPx(56)
    val edgeMarginPx = dpToPx(10)
    val initialY = (dm.heightPixels * 0.28f).toInt()
    isDockedRight = false

    val params = WindowManager.LayoutParams(
      WindowManager.LayoutParams.WRAP_CONTENT,
      WindowManager.LayoutParams.WRAP_CONTENT,
      WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
      WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or WindowManager.LayoutParams.FLAG_LAYOUT_IN_SCREEN,
      PixelFormat.TRANSLUCENT,
    ).apply {
      gravity = Gravity.TOP or Gravity.LEFT
      x = edgeMarginPx
      y = initialY
    }
    layoutParams = params

    val root = LinearLayout(this).apply {
      orientation = LinearLayout.HORIZONTAL
      gravity = Gravity.CENTER_VERTICAL
      layoutDirection = View.LAYOUT_DIRECTION_LTR
      clipChildren = false
      clipToPadding = false
    }

    val orb = FrameLayout(this).apply {
      layoutParams = LinearLayout.LayoutParams(orbSizePx, orbSizePx)
      background = createOrbDrawable(OrbVisualState.IDLE)
      elevation = dpToPx(8).toFloat()
      contentDescription = "زر الأوامر الصوتية العائم"
    }

    val icon = ImageView(this).apply {
      setImageResource(R.drawable.ic_floating_mic)
      setColorFilter(Color.parseColor("#F5DF96"))
      val iconPad = dpToPx(14)
      setPadding(iconPad, iconPad, iconPad, iconPad)
      layoutParams = FrameLayout.LayoutParams(
        FrameLayout.LayoutParams.MATCH_PARENT,
        FrameLayout.LayoutParams.MATCH_PARENT,
      )
    }
    orb.addView(icon)

    val capsule = buildCommandCapsule()
    root.addView(orb)
    root.addView(capsule)

    var downRawX = 0f
    var downRawY = 0f
    var startLeftX = 0
    var startY = 0
    var moved = false
    var inDismissZone = false
    val touchSlop = dpToPx(10)

    orb.setOnTouchListener { view, event ->
      val lp = layoutParams ?: return@setOnTouchListener false
      val screenWidth = resources.displayMetrics.widthPixels
      val screenHeight = resources.displayMetrics.heightPixels

      when (event.action) {
        MotionEvent.ACTION_DOWN -> {
          snapAnimator?.cancel()
          idleDimJob?.cancel()
          view.alpha = 1f
          downRawX = event.rawX
          downRawY = event.rawY
          startLeftX = if (isDockedRight) {
            (screenWidth - edgeMarginPx - orbSizePx).coerceAtLeast(0)
          } else {
            lp.x
          }
          startY = lp.y
          moved = false
          inDismissZone = false

          // Press-and-Hold: Start listening immediately on ACTION_DOWN
          view.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
          startPressAndHoldListening()
          true
        }

        MotionEvent.ACTION_MOVE -> {
          val dx = (event.rawX - downRawX).toInt()
          val dy = (event.rawY - downRawY).toInt()
          if (!moved && (abs(dx) > touchSlop || abs(dy) > touchSlop)) {
            moved = true
            // If dragging, cancel press-and-hold listening
            cancelActiveListening("تم الإلغاء • اسحب لإخفاء الزر")
            capsuleContainer?.visibility = View.GONE
            if (isDockedRight) {
              isDockedRight = false
              arrangeRootForSide(dockRight = false)
              lp.gravity = Gravity.TOP or Gravity.LEFT
            }
            showDismissZone()
          }
          if (moved) {
            val maxX = (screenWidth - orbSizePx).coerceAtLeast(0)
            val maxY = (screenHeight - orbSizePx).coerceAtLeast(0)
            lp.x = (startLeftX + dx).coerceIn(0, maxX)
            lp.y = (startY + dy).coerceIn(0, maxY)
            runCatching { windowManager.updateViewLayout(root, lp) }

            val nowInDismiss = isInsideDismissZone(
              orbCenterX = lp.x + orbSizePx / 2,
              orbCenterY = lp.y + orbSizePx / 2,
              screenWidth = screenWidth,
              screenHeight = screenHeight,
            )
            if (nowInDismiss != inDismissZone) {
              inDismissZone = nowInDismiss
              updateDismissZoneHighlight(nowInDismiss)
              if (nowInDismiss) {
                view.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
              }
            }
          }
          true
        }

        MotionEvent.ACTION_UP, MotionEvent.ACTION_CANCEL -> {
          hideDismissZone()
          if (moved && inDismissZone && event.action == MotionEvent.ACTION_UP) {
            view.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
            stopSelf()
            return@setOnTouchListener true
          }
          if (!moved) {
            // Release: Stop listening, analyze transcript, and execute command!
            view.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
            stopPressAndHoldListeningAndAnalyze()
          } else {
            snapOrbToNearestEdge(lp, orbSizePx, edgeMarginPx)
            scheduleIdleDim()
          }
          true
        }

        else -> false
      }
    }

    orbContainer = orb
    orbIcon = icon
    capsuleContainer = capsule
    overlayRoot = root

    runCatching {
      windowManager.addView(root, params)
    }.onFailure {
      stopSelf()
    }
  }

  private fun buildCommandCapsule(): LinearLayout {
    val capsule = LinearLayout(this).apply {
      orientation = LinearLayout.VERTICAL
      visibility = View.GONE
      layoutDirection = View.LAYOUT_DIRECTION_RTL
      background = GradientDrawable().apply {
        shape = GradientDrawable.RECTANGLE
        cornerRadius = dpToPx(20).toFloat()
        setColor(Color.parseColor("#F0042F22"))
        setStroke(dpToPx(1), Color.parseColor("#D4AF37"))
      }
      elevation = dpToPx(10).toFloat()
      setPadding(dpToPx(12), dpToPx(9), dpToPx(12), dpToPx(9))
      layoutParams = LinearLayout.LayoutParams(
        LinearLayout.LayoutParams.WRAP_CONTENT,
        LinearLayout.LayoutParams.WRAP_CONTENT,
      ).apply {
        marginStart = dpToPx(8)
        marginEnd = dpToPx(8)
      }
    }

    // Header row: status dot + title + cancel button
    val headerRow = LinearLayout(this).apply {
      orientation = LinearLayout.HORIZONTAL
      gravity = Gravity.CENTER_VERTICAL
      layoutParams = LinearLayout.LayoutParams(
        LinearLayout.LayoutParams.MATCH_PARENT,
        LinearLayout.LayoutParams.WRAP_CONTENT,
      )
    }

    val dot = View(this).apply {
      val dotSize = dpToPx(8)
      layoutParams = LinearLayout.LayoutParams(dotSize, dotSize).apply {
        marginEnd = dpToPx(6)
      }
      background = GradientDrawable().apply {
        shape = GradientDrawable.OVAL
        setColor(Color.parseColor("#F5DF96"))
      }
    }

    val title = TextView(this).apply {
      setTextColor(Color.WHITE)
      setTextSize(TypedValue.COMPLEX_UNIT_SP, 12.5f)
      setTypeface(Typeface.DEFAULT_BOLD)
      maxLines = 2
      maxWidth = dpToPx(170)
      layoutParams = LinearLayout.LayoutParams(
        0,
        LinearLayout.LayoutParams.WRAP_CONTENT,
        1f,
      )
    }

    val cancelIcon = ImageView(this).apply {
      setImageResource(R.drawable.ic_close_small)
      setColorFilter(Color.parseColor("#D1FAE5"))
      val pad = dpToPx(4)
      setPadding(pad, pad, pad, pad)
      contentDescription = "إلغاء الأمر الصوتي"
      layoutParams = LinearLayout.LayoutParams(dpToPx(24), dpToPx(24)).apply {
        marginStart = dpToPx(6)
      }
      setOnClickListener {
        if (commandJob?.isActive == true) {
          cancelActiveListening("تم الإلغاء • الذاكرة محررة")
        } else {
          hideCapsuleNow()
        }
      }
    }

    headerRow.addView(dot)
    headerRow.addView(title)
    headerRow.addView(cancelIcon)

    // Live spoken transcript preview
    val transcriptTv = TextView(this).apply {
      visibility = View.GONE
      setTextColor(Color.parseColor("#FDE68A"))
      setTextSize(TypedValue.COMPLEX_UNIT_SP, 12f)
      maxLines = 2
      ellipsize = TextUtils.TruncateAt.END
      maxWidth = dpToPx(205)
      layoutDirection = View.LAYOUT_DIRECTION_LTR
      setPadding(0, dpToPx(4), 0, dpToPx(2))
    }

    // Audio reactive meter bar (visible only while mic is open)
    val meterTrack = FrameLayout(this).apply {
      visibility = View.GONE
      background = GradientDrawable().apply {
        shape = GradientDrawable.RECTANGLE
        cornerRadius = dpToPx(3).toFloat()
        setColor(Color.parseColor("#33FFFFFF"))
      }
      layoutParams = LinearLayout.LayoutParams(dpToPx(170), dpToPx(4)).apply {
        topMargin = dpToPx(6)
      }
    }

    val meterFill = View(this).apply {
      background = GradientDrawable().apply {
        shape = GradientDrawable.RECTANGLE
        cornerRadius = dpToPx(3).toFloat()
        setColor(Color.parseColor("#FDE047"))
      }
      layoutParams = FrameLayout.LayoutParams(dpToPx(14), FrameLayout.LayoutParams.MATCH_PARENT)
    }
    meterTrack.addView(meterFill)

    // Eco badge footer
    val ecoTv = TextView(this).apply {
      text = "⚡ وضع توفير البطارية والرام"
      setTextColor(Color.parseColor("#A7F3D0"))
      setTextSize(TypedValue.COMPLEX_UNIT_SP, 10.5f)
      setPadding(0, dpToPx(4), 0, 0)
    }

    capsule.addView(headerRow)
    capsule.addView(transcriptTv)
    capsule.addView(meterTrack)
    capsule.addView(ecoTv)

    statusDot = dot
    statusTitleView = title
    liveTranscriptView = transcriptTv
    audioMeterTrack = meterTrack
    audioMeterFill = meterFill
    ecoHintView = ecoTv

    return capsule
  }

  private fun arrangeRootForSide(dockRight: Boolean) {
    val root = overlayRoot ?: return
    val orb = orbContainer ?: return
    val capsule = capsuleContainer ?: return
    root.removeAllViews()
    if (dockRight) {
      root.addView(capsule)
      root.addView(orb)
    } else {
      root.addView(orb)
      root.addView(capsule)
    }
  }

  private fun snapOrbToNearestEdge(
    lp: WindowManager.LayoutParams,
    orbSizePx: Int,
    edgeMarginPx: Int,
  ) {
    val root = overlayRoot ?: return
    val screenWidth = resources.displayMetrics.widthPixels
    val centerX = lp.x + orbSizePx / 2
    val targetRight = centerX >= screenWidth / 2
    val startX = lp.x
    val targetX = if (targetRight) {
      (screenWidth - orbSizePx - edgeMarginPx).coerceAtLeast(0)
    } else {
      edgeMarginPx
    }

    snapAnimator?.cancel()
    snapAnimator = ValueAnimator.ofInt(startX, targetX).apply {
      duration = 220L
      interpolator = DecelerateInterpolator()
      addUpdateListener { anim ->
        lp.x = anim.animatedValue as Int
        runCatching { windowManager.updateViewLayout(root, lp) }
      }
      addListener(object : android.animation.AnimatorListenerAdapter() {
        override fun onAnimationEnd(animation: android.animation.Animator) {
          isDockedRight = targetRight
          arrangeRootForSide(dockRight = targetRight)
          lp.gravity = Gravity.TOP or if (targetRight) Gravity.RIGHT else Gravity.LEFT
          lp.x = edgeMarginPx
          runCatching { windowManager.updateViewLayout(root, lp) }
        }
      })
      start()
    }
  }

  private fun showDismissZone() {
    if (dismissZoneContainer != null) return
    val pill = LinearLayout(this).apply {
      orientation = LinearLayout.HORIZONTAL
      gravity = Gravity.CENTER
      background = GradientDrawable().apply {
        shape = GradientDrawable.RECTANGLE
        cornerRadius = dpToPx(24).toFloat()
        setColor(Color.parseColor("#E67F1D1D"))
        setStroke(dpToPx(1), Color.parseColor("#FCA5A5"))
      }
      elevation = dpToPx(10).toFloat()
      setPadding(dpToPx(18), dpToPx(10), dpToPx(18), dpToPx(10))
    }
    val label = TextView(this).apply {
      text = "✕ اسحب هنا لإخفاء الزر العائم"
      setTextColor(Color.WHITE)
      setTextSize(TypedValue.COMPLEX_UNIT_SP, 13f)
      setTypeface(Typeface.DEFAULT_BOLD)
    }
    pill.addView(label)

    val params = WindowManager.LayoutParams(
      WindowManager.LayoutParams.WRAP_CONTENT,
      WindowManager.LayoutParams.WRAP_CONTENT,
      WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
      WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or WindowManager.LayoutParams.FLAG_NOT_TOUCHABLE,
      PixelFormat.TRANSLUCENT,
    ).apply {
      gravity = Gravity.BOTTOM or Gravity.CENTER_HORIZONTAL
      y = dpToPx(36)
    }

    dismissZoneContainer = pill
    runCatching { windowManager.addView(pill, params) }
  }

  private fun updateDismissZoneHighlight(highlighted: Boolean) {
    val zone = dismissZoneContainer ?: return
    val scale = if (highlighted) 1.1f else 1f
    zone.animate().scaleX(scale).scaleY(scale).setDuration(120L).start()
    (zone.background as? GradientDrawable)?.setColor(
      Color.parseColor(if (highlighted) "#FFDC2626" else "#E67F1D1D"),
    )
  }

  private fun hideDismissZone() {
    dismissZoneContainer?.let { view ->
      runCatching { windowManager.removeView(view) }
    }
    dismissZoneContainer = null
  }

  private fun isInsideDismissZone(
    orbCenterX: Int,
    orbCenterY: Int,
    screenWidth: Int,
    screenHeight: Int,
  ): Boolean {
    val targetCenterX = screenWidth / 2
    val targetCenterY = screenHeight - dpToPx(58)
    val dx = abs(orbCenterX - targetCenterX)
    val dy = abs(orbCenterY - targetCenterY)
    return dx <= dpToPx(105) && dy <= dpToPx(64)
  }

  private fun startPressAndHoldListening() {
    idleDimJob?.cancel()
    hideCapsuleJob?.cancel()
    ecoIdleUnloadJob?.cancel()
    orbContainer?.alpha = 1f
    lastObservedSpokenText = ""

    val previousJob = commandJob
    val pressDeferred = CompletableDeferred<Unit>()
    activeListeningDeferred?.cancel()
    activeListeningDeferred = pressDeferred
    isPressHeld.set(true)
    isRecordingActive.set(false)

    setOrbVisual(OrbVisualState.LOADING)
    showActiveCapsule(
      title = "تجهيز الميكروفون...",
      dotColor = "#FDE047",
      showMeter = false,
      ecoText = "⚡ استمر بالضغط حتى يظهر اللون الأحمر",
    )

    commandJob = serviceScope.launch {
      previousJob?.cancelAndJoin()

      val app = applicationContext as AlawniVoiceApplication
      val setupData = withContext(Dispatchers.IO) {
        val currentSettings = app.settingsRepository.settingsFlow.first()
        val shortcuts = app.voiceShortcutRepository.getAllShortcuts()
        val englishModel = pickBestInstalledEnglishModel(app)
        Triple(currentSettings, shortcuts, englishModel)
      }
      val currentSettings = setupData.first
      val shortcuts = setupData.second
      val englishModel = setupData.third
      val ecoAutoRelease = currentSettings.ecoFloatingAutoRelease

      if (shortcuts.isEmpty()) {
        showTransientStatus(
          title = "أضف اختصارات من تبويب الأوامر أولاً",
          dotColor = "#FDE047",
          durationMs = 2600L,
        )
        setOrbVisual(OrbVisualState.IDLE)
        return@launch
      }

      if (englishModel == null) {
        showTransientStatus(
          title = "يرجى تنزيل حزمة الإنجليزية (Parakeet أو Zipformer)",
          dotColor = "#FDE047",
          durationMs = 3000L,
        )
        setOrbVisual(OrbVisualState.IDLE)
        return@launch
      }

      if (pressDeferred.isCompleted || !isPressHeld.get()) {
        showTransientStatus(
          title = "استمر بالضغط ثم تحدث وأفلت يدك",
          dotColor = "#FDE047",
          durationMs = 2000L,
        )
        setOrbVisual(OrbVisualState.IDLE)
        return@launch
      }

      val engine = app.speechEngineManager
      var micStarted = false
      var completedWithSuccess = false

      try {
        val needsLoad = withContext(Dispatchers.IO) {
          if (engine.micStatus.value == MicStatus.LISTENING) {
            engine.stopListening()
          }
          engine.clearTranscript()
          engine.activeModel.value?.id != englishModel.id ||
            engine.activeLanguage.value != SupportedLanguage.ENGLISH
        }

        if (needsLoad) {
          setOrbVisual(OrbVisualState.LOADING)
          showActiveCapsule(
            title = "جاري تجهيز المحرك... استمر بالضغط",
            dotColor = "#FDE047",
            showMeter = false,
            ecoText = "⚡ تحميل مؤقت للذاكرة",
          )
          val loadResult = withContext(Dispatchers.IO) {
            engine.loadModel(
              englishModel.id,
              SupportedLanguage.ENGLISH,
              currentSettings.cpuThreads,
            )
          }
          if (loadResult.isFailure) {
            showTransientStatus(
              title = "تعذر تحميل النموذج الإنجليزي",
              dotColor = "#FCA5A5",
              durationMs = 2600L,
            )
            return@launch
          }
        }

        if (pressDeferred.isCompleted || !isPressHeld.get()) {
          showTransientStatus(
            title = "استمر بالضغط حتى يظهر اللون الأحمر ثم تحدث",
            dotColor = "#FDE047",
            durationMs = 2200L,
          )
          return@launch
        }

        updateNotificationState(isActiveListening = true)
        setOrbVisual(OrbVisualState.LISTENING)
        showActiveCapsule(
          title = "تحدث الآن... وأفلت يدك عند الانتهاء",
          dotColor = "#EF4444",
          showMeter = true,
          ecoText = if (ecoAutoRelease) "⚡ سيتم تفريغ الرام عند الإفلات" else "🎙️ ضغط مستمر للاستماع",
        )

        audioMeterJob?.cancel()
        audioMeterJob = serviceScope.launch {
          engine.audioLevel.collect { level ->
            updateAudioMeterBar(level)
          }
        }

        engine.startListening(
          onLiveUpdate = { snapshot ->
            val display = snapshot.fullText.ifBlank { snapshot.partialText }.trim()
            if (display.isNotBlank()) {
              lastObservedSpokenText = display
              serviceScope.launch {
                liveTranscriptView?.apply {
                  text = "“$display”"
                  visibility = View.VISIBLE
                }
              }
            }
          },
          onAutoStopped = {
            if (!pressDeferred.isCompleted) {
              pressDeferred.complete(Unit)
            }
          },
        )
        micStarted = true
        isRecordingActive.set(true)

        // Wait until finger release (ACTION_UP) or timeout failsafe
        withTimeoutOrNull(COMMAND_TIMEOUT_MS) {
          pressDeferred.await()
        }

        isRecordingActive.set(false)
        setOrbVisual(OrbVisualState.LOADING)
        showActiveCapsule(
          title = "جاري تحليل الأمر الصوتي...",
          dotColor = "#FDE047",
          showMeter = false,
          ecoText = "⚡ جاري المعالجة المحلية",
        )

        val sessionResult = withContext(Dispatchers.IO) {
          val res = engine.stopListening()
          micStarted = false
          engine.clearTranscript()
          res
        }

        val finalText = sessionResult?.text.orEmpty().ifBlank { lastObservedSpokenText }.trim()
        if (finalText.isBlank()) {
          val err = engine.errorMessage.value
          showTransientStatus(
            title = if (!err.isNullOrBlank()) err else "لم يتم التقاط صوت واضح",
            dotColor = "#FDE047",
            durationMs = 2200L,
            ecoText = if (ecoAutoRelease) "✓ تم تفريغ الذاكرة (0 MB)" else null,
          )
          return@launch
        }

        val match = VoiceCommandMatcher.match(finalText, shortcuts)
        val bareCloseTarget = if (match == null && VoiceCommandMatcher.isBareCloseCommand(finalText)) {
          lastLaunchedShortcut
        } else {
          null
        }
        if (match != null) {
          completedWithSuccess = true
          setOrbVisual(OrbVisualState.SUCCESS)
          if (match.isCloseCommand) {
            closeMatchedShortcut(app, match.shortcut, ecoAutoRelease)
          } else {
            launchMatchedShortcut(app, match.shortcut, finalText, ecoAutoRelease)
          }
        } else if (bareCloseTarget != null) {
          completedWithSuccess = true
          setOrbVisual(OrbVisualState.SUCCESS)
          closeMatchedShortcut(app, bareCloseTarget, ecoAutoRelease)
        } else {
          showTransientStatus(
            title = "لا يوجد تطابق لـ: $finalText",
            dotColor = "#FDE047",
            durationMs = 2600L,
            ecoText = if (ecoAutoRelease) "✓ تم تفريغ الذاكرة (0 MB)" else null,
          )
        }
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        showTransientStatus(
          title = "خطأ: ${e.localizedMessage ?: "تعذر تنفيذ الأمر"}",
          dotColor = "#FCA5A5",
          durationMs = 2400L,
        )
      } finally {
        withContext(NonCancellable) {
          isRecordingActive.set(false)
          if (activeListeningDeferred === pressDeferred) {
            activeListeningDeferred = null
          }
          audioMeterJob?.cancelAndJoin()
          audioMeterJob = null

          withContext(Dispatchers.IO) {
            if (micStarted || engine.micStatus.value == MicStatus.LISTENING) {
              runCatching { engine.stopListening() }
            }
            runCatching { engine.clearTranscript() }
          }

          if (ecoAutoRelease) {
            scheduleEcoIdleUnload(engine)
          }

          if (!completedWithSuccess) {
            setOrbVisual(OrbVisualState.IDLE)
          }
          updateNotificationState(isActiveListening = false)
          scheduleIdleDim()
        }
      }
    }
  }

  private fun scheduleEcoIdleUnload(engine: com.alawni.voice.speech.SpeechEngineManager) {
    ecoIdleUnloadJob?.cancel()
    ecoIdleUnloadJob = serviceScope.launch {
      delay(ECO_IDLE_UNLOAD_DELAY_MS)
      if (!isPressHeld.get() && !isRecordingActive.get() && commandJob?.isActive != true) {
        withContext(Dispatchers.IO) {
          runCatching { engine.unloadEngineAsync() }
        }
      }
    }
  }

  private fun stopPressAndHoldListeningAndAnalyze() {
    isPressHeld.set(false)
    val deferred = activeListeningDeferred
    if (deferred != null && !deferred.isCompleted) {
      if (isRecordingActive.get()) {
        setOrbVisual(OrbVisualState.LOADING)
        showActiveCapsule(
          title = "جاري تحليل الأمر الصوتي...",
          dotColor = "#FDE047",
          showMeter = false,
          ecoText = "⚡ جاري التنفيذ",
        )
      }
      deferred.complete(Unit)
    } else if (commandJob?.isActive != true) {
      hideCapsuleNow()
      setOrbVisual(OrbVisualState.IDLE)
      scheduleIdleDim()
    }
  }

  private suspend fun launchMatchedShortcut(
    app: AlawniVoiceApplication,
    shortcut: VoiceShortcutEntity,
    spokenText: String,
    ecoAutoRelease: Boolean,
  ) {
    orbContainer?.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
    val launched = app.installedAppsRepository.launchApp(shortcut.targetPackageName)
    if (launched) {
      lastLaunchedShortcut = shortcut
      withContext(Dispatchers.IO) {
        app.voiceShortcutRepository.recordUsage(shortcut.id)
      }
      showTransientStatus(
        title = "✓ تم فتح ${shortcut.targetAppName}",
        dotColor = "#10B981",
        durationMs = 1500L,
        ecoText = "🎙️ الزر جاهز الآن لاستقبال أمر ثانٍ",
      )
    } else {
      showTransientStatus(
        title = "تعذر فتح ${shortcut.targetAppName} ($spokenText)",
        dotColor = "#FCA5A5",
        durationMs = 2400L,
      )
    }
  }

  private fun closeMatchedShortcut(
    app: AlawniVoiceApplication,
    shortcut: VoiceShortcutEntity,
    ecoAutoRelease: Boolean,
  ) {
    orbContainer?.performHapticFeedback(HapticFeedbackConstants.VIRTUAL_KEY)
    app.installedAppsRepository.forceStopPackage(shortcut.targetPackageName)
    runCatching {
      val homeIntent = Intent(Intent.ACTION_MAIN).apply {
        addCategory(Intent.CATEGORY_HOME)
        addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
      }
      startActivity(homeIntent)
    }
    showTransientStatus(
      title = "✓ تم إغلاق ${shortcut.targetAppName}",
      dotColor = "#10B981",
      durationMs = 1500L,
      ecoText = "🎙️ الزر جاهز الآن لاستقبال أمر ثانٍ",
    )
  }

  private fun cancelActiveListening(message: String) {
    isPressHeld.set(false)
    isRecordingActive.set(false)
    activeListeningDeferred?.cancel()
    activeListeningDeferred = null
    commandJob?.cancel()
    commandJob = null
    setOrbVisual(OrbVisualState.IDLE)
    showTransientStatus(
      title = message,
      dotColor = "#FDE047",
      durationMs = 1600L,
      ecoText = "✓ وضع السكون نشط",
    )
  }

  private fun pickBestInstalledEnglishModel(app: AlawniVoiceApplication): SpeechModelSpec? {
    if (app.downloadManager.states.value.values.none { it is ModelDownloadState.Installed }) {
      app.downloadManager.refreshAllStates()
    }
    val installedIds = app.downloadManager.states.value
      .filterValues { it is ModelDownloadState.Installed }
      .keys
    val models = app.catalogRepository.loadCatalog().models
      .filter { it.id in installedIds && it.supports(SupportedLanguage.ENGLISH.code) }

    return models.firstOrNull { it.id == "parakeet-tdt-ctc-110m-en-int8" }
      ?: models.firstOrNull { it.id == "zipformer-streaming-en-2023" }
      ?: models.firstOrNull { it.resolvedEngineType() == EngineType.ZIPFORMER_ONLINE }
      ?: models.firstOrNull { it.resolvedEngineType() == EngineType.NEMO_CTC_VAD }
      ?: models.firstOrNull { it.resolvedEngineType() == EngineType.OMNILINGUAL_CTC_VAD }
      ?: models.firstOrNull { it.id == "parakeet-tdt-0.6b-v2-en-int8" }
      ?: models.firstOrNull()
  }

  private fun setOrbVisual(state: OrbVisualState) {
    val orb = orbContainer ?: return
    orb.background = createOrbDrawable(state)
    when (state) {
      OrbVisualState.LISTENING -> {
        orbIcon?.setColorFilter(Color.WHITE)
        pulseAnimator?.cancel()
        pulseAnimator = ObjectAnimator.ofPropertyValuesHolder(
          orb,
          PropertyValuesHolder.ofFloat(View.SCALE_X, 1f, 1.12f),
          PropertyValuesHolder.ofFloat(View.SCALE_Y, 1f, 1.12f),
        ).apply {
          duration = 520L
          repeatCount = ValueAnimator.INFINITE
          repeatMode = ValueAnimator.REVERSE
          start()
        }
      }
      OrbVisualState.LOADING -> {
        pulseAnimator?.cancel()
        orb.scaleX = 1.04f
        orb.scaleY = 1.04f
        orbIcon?.setColorFilter(Color.parseColor("#FDE047"))
      }
      OrbVisualState.SUCCESS -> {
        pulseAnimator?.cancel()
        orb.scaleX = 1.06f
        orb.scaleY = 1.06f
        orbIcon?.setColorFilter(Color.parseColor("#A7F3D0"))
      }
      OrbVisualState.IDLE -> {
        pulseAnimator?.cancel()
        orb.scaleX = 1f
        orb.scaleY = 1f
        orbIcon?.setColorFilter(Color.parseColor("#F5DF96"))
      }
    }
  }

  private fun updateAudioMeterBar(rms: Float) {
    val fill = audioMeterFill ?: return
    val maxWidthPx = dpToPx(170)
    val clamped = rms.coerceIn(0f, 1f)
    val targetWidth = dpToPx(10) + ((maxWidthPx - dpToPx(10)) * clamped).toInt()
    val lp = fill.layoutParams
    if (lp.width != targetWidth) {
      lp.width = targetWidth
      fill.layoutParams = lp
    }
  }

  private fun showActiveCapsule(
    title: String,
    dotColor: String,
    showMeter: Boolean,
    ecoText: String? = null,
  ) {
    hideCapsuleJob?.cancel()
    idleDimJob?.cancel()
    orbContainer?.alpha = 1f
    statusTitleView?.text = title
    (statusDot?.background as? GradientDrawable)?.setColor(Color.parseColor(dotColor))
    liveTranscriptView?.apply {
      text = ""
      visibility = View.GONE
    }
    audioMeterTrack?.visibility = if (showMeter) View.VISIBLE else View.GONE
    ecoHintView?.text = ecoText ?: "⚡ وضع توفير البطارية والرام"
    capsuleContainer?.visibility = View.VISIBLE
  }

  private fun showTransientStatus(
    title: String,
    dotColor: String,
    durationMs: Long,
    ecoText: String? = null,
  ) {
    hideCapsuleJob?.cancel()
    idleDimJob?.cancel()
    orbContainer?.alpha = 1f
    statusTitleView?.text = title
    (statusDot?.background as? GradientDrawable)?.setColor(Color.parseColor(dotColor))
    audioMeterTrack?.visibility = View.GONE
    if (!ecoText.isNullOrBlank()) {
      ecoHintView?.text = ecoText
    }
    capsuleContainer?.visibility = View.VISIBLE
    hideCapsuleJob = serviceScope.launch {
      delay(durationMs)
      hideCapsuleNow()
      scheduleIdleDim()
    }
  }

  private fun hideCapsuleNow() {
    capsuleContainer?.visibility = View.GONE
    liveTranscriptView?.apply {
      text = ""
      visibility = View.GONE
    }
    audioMeterTrack?.visibility = View.GONE
    if (commandJob?.isActive != true) {
      setOrbVisual(OrbVisualState.IDLE)
    }
  }

  private fun scheduleIdleDim() {
    idleDimJob?.cancel()
    idleDimJob = serviceScope.launch {
      delay(IDLE_DIM_DELAY_MS)
      if (commandJob?.isActive != true && capsuleContainer?.visibility != View.VISIBLE) {
        orbContainer?.animate()?.alpha(IDLE_ALPHA)?.setDuration(320L)?.start()
      }
    }
  }

  private fun createOrbDrawable(state: OrbVisualState): GradientDrawable {
    val fillHex = when (state) {
      OrbVisualState.IDLE -> "#EE053B2B"
      OrbVisualState.LOADING -> "#F00F4C3A"
      OrbVisualState.LISTENING -> "#F2DC2626"
      OrbVisualState.SUCCESS -> "#F2059669"
    }
    val strokeHex = when (state) {
      OrbVisualState.IDLE -> "#D4AF37"
      OrbVisualState.LOADING -> "#FDE047"
      OrbVisualState.LISTENING -> "#FEF08A"
      OrbVisualState.SUCCESS -> "#A7F3D0"
    }
    return GradientDrawable().apply {
      shape = GradientDrawable.OVAL
      setColor(Color.parseColor(fillHex))
      setStroke(dpToPx(2), Color.parseColor(strokeHex))
    }
  }

  private fun createNotificationChannel() {
    val manager = getSystemService(NotificationManager::class.java) ?: return
    if (manager.getNotificationChannel(CHANNEL_ID) == null) {
      val channel = NotificationChannel(
        CHANNEL_ID,
        getString(R.string.floating_channel_name),
        NotificationManager.IMPORTANCE_MIN,
      ).apply {
        setShowBadge(false)
        setSound(null, null)
        enableVibration(false)
      }
      manager.createNotificationChannel(channel)
    }
  }

  private fun updateNotificationState(isActiveListening: Boolean) {
    val manager = getSystemService(NotificationManager::class.java) ?: return
    manager.notify(NOTIFICATION_ID, buildNotification(isActiveListening))
  }

  private fun buildNotification(isActiveListening: Boolean): Notification {
    val openIntent = PendingIntent.getActivity(
      this,
      0,
      Intent(this, MainActivity::class.java),
      PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
    )
    val stopIntent = PendingIntent.getService(
      this,
      1,
      Intent(this, FloatingVoiceCommandService::class.java).apply { action = ACTION_STOP },
      PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
    )
    val contentText = if (isActiveListening) {
      "🎙️ جاري الاستماع لأمر صوتي محلي..."
    } else {
      getString(R.string.floating_service_text)
    }
    return NotificationCompat.Builder(this, CHANNEL_ID)
      .setContentTitle(getString(R.string.floating_service_title))
      .setContentText(contentText)
      .setSmallIcon(R.drawable.ic_floating_mic)
      .setPriority(NotificationCompat.PRIORITY_MIN)
      .setSilent(true)
      .setOngoing(true)
      .setContentIntent(openIntent)
      .addAction(R.drawable.ic_close_small, "إيقاف الزر", stopIntent)
      .build()
  }

  private fun dpToPx(dp: Int): Int =
    TypedValue.applyDimension(
      TypedValue.COMPLEX_UNIT_DIP,
      dp.toFloat(),
      resources.displayMetrics,
    ).toInt()

  private enum class OrbVisualState {
    IDLE,
    LOADING,
    LISTENING,
    SUCCESS,
  }

  companion object {
    private const val CHANNEL_ID = "alawni_floating_orb_channel"
    private const val NOTIFICATION_ID = 4109
    private const val COMMAND_TIMEOUT_MS = 20_000L
    private const val ECO_IDLE_UNLOAD_DELAY_MS = 25_000L
    private const val IDLE_DIM_DELAY_MS = 2_400L
    private const val IDLE_ALPHA = 0.72f

    const val ACTION_START = "com.alawni.voice.action.START_FLOATING"
    const val ACTION_STOP = "com.alawni.voice.action.STOP_FLOATING"

    private val _isRunning = MutableStateFlow(false)
    val isRunningFlow: StateFlow<Boolean> = _isRunning.asStateFlow()

    fun hasOverlayPermission(context: Context): Boolean = Settings.canDrawOverlays(context)

    fun hasMicPermission(context: Context): Boolean =
      ContextCompat.checkSelfPermission(context, Manifest.permission.RECORD_AUDIO) ==
        PackageManager.PERMISSION_GRANTED

    fun hasRequiredPermissions(context: Context): Boolean =
      hasOverlayPermission(context) && hasMicPermission(context)

    fun start(context: Context) {
      val intent = Intent(context, FloatingVoiceCommandService::class.java).apply {
        action = ACTION_START
      }
      runCatching {
        context.startForegroundService(intent)
      }
    }

    fun stop(context: Context) {
      val intent = Intent(context, FloatingVoiceCommandService::class.java).apply {
        action = ACTION_STOP
      }
      runCatching { context.stopService(intent) }
    }
  }
}
