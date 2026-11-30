package dev.veyra.app

import dev.veyra.platform.BlockingIo
import dev.veyra.acquisition.AcquisitionCaptureFactory
import dev.veyra.acquisition.AcquisitionResolution
import dev.veyra.acquisition.AcquisitionCoordinator
import dev.veyra.acquisition.DownloadBatchCoordinator
import dev.veyra.artwork.ArtworkCache
import dev.veyra.artwork.ArtworkFiles
import dev.veyra.data.CatalogLibraryUndo
import dev.veyra.data.LibraryStore
import dev.veyra.data.PlaybackAcquisitionView
import dev.veyra.data.QueueAdmissionOperation
import dev.veyra.data.executionContext
import dev.veyra.data.StoreStatus
import dev.veyra.data.getOrThrow
import dev.veyra.downloads.DownloadCoordinator
import dev.veyra.downloads.DownloadFiles
import dev.veyra.downloads.DownloadActivation
import dev.veyra.diagnostics.*
import dev.veyra.diagnostics.DiagnosticComponent as Component
import dev.veyra.diagnostics.DiagnosticOperation.*
import dev.veyra.model.*
import dev.veyra.playback.*
import dev.veyra.source.*
import dev.veyra.source.commons.CommonsSource
import dev.veyra.source.execution.AppSourceResolver
import dev.veyra.source.execution.KmpMediaGateway
import dev.veyra.source.network.SafeHttp
import dev.veyra.source.network.createSafeHttp
import dev.veyra.source.podcast.PodcastSource
import dev.veyra.source.youtube.YouTubeKmpMediaGateway
import dev.veyra.source.youtube.YouTubeTransferProgress
import dev.veyra.source.youtube.YouTubeTransferResult
import dev.veyra.ui.design.TextKey
import dev.veyra.ui.downloads.DownloadSurfaceOrigin
import dev.veyra.ui.downloads.downloadSurface
import dev.veyra.ui.music.*
import dev.veyra.ui.podcasts.*
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit

sealed interface AppInitialization {
    data object Loading : AppInitialization
    data object Ready : AppInitialization
    data class Failed(val failure: AppFailure) : AppInitialization
}

data class AppNotice(val id: String = newEntityId("notice"), val text: TextKey? = null, val failure: AppFailure? = null)
data class PodcastDetailStatus(
    val refreshing: Set<String> = emptySet(),
    val failures: Map<String, AppFailure> = emptyMap(),
    val options: Map<String, PodcastListOptions> = emptyMap(),
)

/** Lets the first frames and Room bootstrap settle before native runtime preparation. */
private const val PLAYER_PROGRAM_PREWARM_DELAY_MS = 1_500L
/** Waits before re-trying launch discovery after a missing network; a final attempt follows them. */
private val DISCOVERY_NETWORK_RETRIES_MS = longArrayOf(3_000L, 6_000L)

/**
 * One app-lifetime composition root. Screens emit intents; they never construct clients, players,
 * Room databases, or media transfer implementations. The optional seams are for real integration
 * tests; the default acquisition gateway is always kmpYT.
 */
class AppContainer(
    val platform: PlatformServices,
    parentScope: CoroutineScope,
    private val http: SafeHttp = createSafeHttp(platform.diagnosticJournal?.diagnostics ?: Diagnostics.None),
    gateway: KmpMediaGateway = YouTubeKmpMediaGateway(platform.youtube),
    private val clock: Clock = SystemClock(),
    private val playbackTestHooks: PlaybackTestHooks = PlaybackTestHooks(),
) {
    private val lifetime = SupervisorJob(parentScope.coroutineContext[Job])
    private val scope = CoroutineScope(parentScope.coroutineContext + lifetime + Dispatchers.Default)
    private val effectsLifetime = SupervisorJob(lifetime)
    private val effects = CoroutineScope(scope.coroutineContext + effectsLifetime)
    private val lifecycleLock = Mutex()
    private val closedState = MutableStateFlow(false)
    private var closed: Boolean
        get() = closedState.value
        set(value) { closedState.value = value }
    // Guarded by lifecycleLock. A second close must not falsely certify released owners.
    private var closeFailure: AppFailure? = null
    private var closePreludeAttempted = false
    private var dependentCloseAttempted = false
    private var dependentOwnerCloseFailed = false
    /** A process-lifetime pin, not a claim that native cleanup has succeeded. */
    internal val retainedForCleanup: Boolean get() = AppCleanupOwners.contains(this)
    private val dependencyReleaseAcknowledged = MutableStateFlow(false)
    /**
     * Positive host handoff receipt. False before close and while any application-owned cleanup
     * is unacknowledged; neither an empty pin registry nor a returned exception proves release.
     * Historical persistence failures may remain sticky after all dependent owners are consumed.
     */
    internal val dependencyReleaseSafeAfterClose: Boolean get() = dependencyReleaseAcknowledged.value
    private val rejectedResourceLock = Mutex()
    private val rejectedResources = mutableListOf<PlaybackResource>()
    private var rejectedResourceFailure: AppFailure? = null
    // Completion includes policy-return failure cleanup, not just the inner request coroutine.
    private val activeAcquisitions = MutableStateFlow<List<CompletableDeferred<Unit>>>(emptyList())
    internal val diagnostics = platform.diagnosticJournal?.diagnostics ?: Diagnostics.None
    val store: LibraryStore = platform.store.also { it.attachDiagnostics(diagnostics) }
    private val downloadCoverageAcknowledged = MutableStateFlow(false)
    private val executionGateway = PolicyMediaGateway(gateway, object : PolicyMediaGatewayHooks {
        override suspend fun <T> online(block: suspend () -> T): T = this@AppContainer.online(block)
        override suspend fun prepareMediaRuntime() = platform.prepareMediaRuntime()
        override fun checkOpen() {
            if (closed) throw VeyraException(AppFailure(FailureCode.INVALID_STATE))
        }
        override fun acquisitionStarted(completion: CompletableDeferred<Unit>) {
            activeAcquisitions.update { it + completion }
        }
        override fun acquisitionFinished(completion: CompletableDeferred<Unit>) {
            activeAcquisitions.update { old -> old.filterNot { it === completion } }
        }
        override suspend fun releaseRejectedResource(resource: PlaybackResource) =
            this@AppContainer.releaseRejectedResource(resource)
        override fun reportRejectedResourceFailure(failure: AppFailure) = this@AppContainer.fail(failure)
    })
    val files = DownloadFiles("${platform.dataDirectory}/media")
    // One same-owner schema3 composition shared by playback, durable downloads and UI actions.
    private val acquisitionOwner = AppAcquisitionOwner(store, executionGateway, files, platform.localValidator, clock,
        offline = { closed || store.state.value.settings.offlineOnly })
    val resolver = AppSourceResolver(store, files, platform.validator, executionGateway, clock,
        materializationEvidence = acquisitionOwner.materializationEvidence)
    val playback = PlaybackController(store, platform.engine, resolver, scope, clock,
        // Each periodic save is a full transactional library read, write and readback (the D006
        // integrity guard). Pause, seek, stop and backgrounding still save at once.
        checkpointIntervalMs = 15_000,
        acquisition = acquisitionOwner.playbackServices, testHooks = playbackTestHooks, diagnostics = diagnostics)
    private val acquisition = acquisitionOwner.acquisition
    private val downloadBatches = acquisitionOwner.batches
    private val acquisitionDependencies = acquisitionOwner.downloadDependencies(
        beforePhysicalDelete = { asset -> playback.releaseForMaterializationRemoval(asset).getOrThrow() },
        beforePhysicalAdoption = { producer -> playback.releaseForAssetRemoval(producer.mediaId).getOrThrow() },
        requireOwnerAdmission = ::requireDownloadOwnerAdmission,
        atomicSourceStaging = platform.atomicSourceStaging,
        diagnostics = diagnostics,
    )
    val downloads = DownloadCoordinator(store, files, resolver, executionGateway, platform.validator,
        platform.engine.capabilities, scope, platform.downloadExecution, clock,
        // Work, network and settings changes wake the scheduler at once; this poll is only the
        // fallback for timed retries and foreign lease expiry. Each pass reads the whole library,
        // so a one-second poll kept the CPU busy (and the phone warm) with nothing to do.
        pollingMs = 15_000,
        // With no download work pending or timed, nothing is due until a change signals the loops.
        idlePollingMs = 600_000,
        beforePhysicalDelete = { asset -> playback.releaseForAssetRemoval(asset.mediaId).getOrThrow() },
        networkState = platform.downloadNetworkState,
        acquisitionDependencies = acquisitionDependencies)
    /** UI projection only: durable completion is not proof that this process checked the file. */
    val library: StateFlow<AppSnapshot> = downloads.presentation
    private val podcastsSource = PodcastSource(http, nowMs = clock::epochMs)
    private val commonsSource = CommonsSource(http, nowMs = clock::epochMs)
    private val artwork = ArtworkCache(store, ArtworkFiles("${platform.dataDirectory}/artwork"), http)
    private val artworkPermits = Semaphore(3)

    private val mutableInitialization = MutableStateFlow<AppInitialization>(AppInitialization.Loading)
    val initialization = mutableInitialization.asStateFlow()
    private val mutableNavigation = MutableStateFlow(AppNavigation())
    val navigation = mutableNavigation.asStateFlow()
    private val mutableSearch = MutableStateFlow(SearchUiState())
    val search = mutableSearch.asStateFlow()
    private val mutableDiscovery = MutableStateFlow(CatalogUiState())
    val discovery = mutableDiscovery.asStateFlow()
    private val mutableCollections = MutableStateFlow<Map<String, CollectionUiState>>(emptyMap())
    val collections = mutableCollections.asStateFlow()
    private val mutablePodcasts = MutableStateFlow(PodcastsUiState())
    val podcasts = mutablePodcasts.asStateFlow()
    /** Paired canonical playback projection; null until the first post-initialize read barrier. */
    private val mutablePodcastProgress = MutableStateFlow<PodcastProgressView?>(null)
    val podcastProgress = mutablePodcastProgress.asStateFlow()
    private val mutablePodcastDetails = MutableStateFlow(PodcastDetailStatus())
    val podcastDetails = mutablePodcastDetails.asStateFlow()
    private val mutableNotice = MutableStateFlow<AppNotice?>(null)
    val notice = mutableNotice.asStateFlow()
    private val mutableFailureNotices = MutableStateFlow<List<AppNotice>>(emptyList())
    internal val failureNotices = mutableFailureNotices.asStateFlow()
    // Null means a user session has ACKed native coverage and activated the sole coordinator.
    // Never persist this process-local assertion, or turn a rejected tap into a delayed intent.
    private val mutableDownloadRestriction = MutableStateFlow<AppFailure?>(
        AppFailure(FailureCode.BACKGROUND_RESTRICTED, "download_activation_required"))
    val downloadRestriction: StateFlow<AppFailure?> = mutableDownloadRestriction.asStateFlow()
    private val undoLibrary = MutableStateFlow<CatalogLibraryUndo?>(null)
    private val mutableStorageBytes = MutableStateFlow<Long?>(null)
    val storageBytes = mutableStorageBytes.asStateFlow()
    /** The availability wait the current online playback preparation honors, for the countdown. */
    val playbackWait: StateFlow<dev.veyra.source.youtube.SourcePlaybackWait?> get() = platform.youtube.playbackWait
    val musicOptions: StateFlow<MusicUiOptions> = combine(store.state, playback.state, undoLibrary,
        store.catalogLibraryUndoAvailability) { _, player, undo, availability ->
        MusicUiOptions(
            downloadableProviders = setOf(SourceProvider.YOUTUBE, SourceProvider.RSS, SourceProvider.COMMONS),
            undoableQueueContexts = player.undoableQueueContexts,
            // Advisory presentation only. The actual restore revalidates the complete saved frame
            // inside the same-owner write transaction.
            canUndoLibrary = undo != null && availability.accepts(undo),
            // Local import needs a central-library execution contract; never advertise an alternate engine.
            supportsImport = false,
            minSpeed = platform.engine.capabilities.minSpeed,
            maxSpeed = platform.engine.capabilities.maxSpeed,
        )
    }.stateIn(effects, SharingStarted.Eagerly, MusicUiOptions(supportsImport = false))

    private val actions = Channel<suspend () -> Unit>(128)
    private val navigationWrites = Channel<Unit>(Channel.CONFLATED)
    private var searchJob: Job? = null
    private var discoveryJob: Job? = null
    private var feedJob: Job? = null
    private var refreshJob: Job? = null
    private var mediaRuntimeJob: Job? = null
    private val collectionJobs = MutableStateFlow<Map<String, Job>>(emptyMap())
    private val discoveryGeneration = MutableStateFlow(0L)

    private suspend fun releaseRejectedResource(resource: PlaybackResource): Unit = rejectedResourceLock.withLock {
        if (rejectedResources.none { it === resource }) rejectedResources += resource
        try {
            resource.close()
            rejectedResources.removeAll { it === resource }
        } catch (error: Throwable) {
            if (rejectedResourceFailure == null) rejectedResourceFailure = failureOf(error)
            throw error
        }
    }

    /** Retry each retained owner, but a previously failed close never becomes a clean-close claim. */
    private suspend fun drainRejectedResources(): Unit = rejectedResourceLock.withLock {
        for (resource in rejectedResources.toList()) {
            try {
                resource.close()
                rejectedResources.removeAll { it === resource }
            } catch (error: Throwable) {
                if (rejectedResourceFailure == null) rejectedResourceFailure = failureOf(error)
            }
        }
        rejectedResourceFailure?.let { throw VeyraException(it) }
    }

    suspend fun initialize() = diagnostics.trace(Component.APP, INITIALIZE) { lifecycleLock.withLock { initializeLocked() } }

    /**
     * A native wake may open Room to repair schedules, but must not open a user session. In
     * particular this does not create media/artwork directories, validate historical assets,
     * restore playback/navigation, look up a saved collection, or request a native execution gate.
     */
    suspend fun initializeScheduling() = lifecycleLock.withLock {
        check(!closed)
        try { downloads.initializeScheduling() }
        catch (cancelled: CancellationException) { throw cancelled }
        catch (error: Exception) {
            val failure = failureOf(error)
            if (mutableInitialization.value !is AppInitialization.Ready) {
                mutableInitialization.value = AppInitialization.Failed(failure)
            }
            throw VeyraException(failure)
        }
    }

    /** Explicit visible-session activation/retry. This never replays rejected enqueue/resume taps. */
    suspend fun activateUserDownloads(): Boolean = lifecycleLock.withLock {
        check(!closed)
        if (mutableInitialization.value !is AppInitialization.Ready) return@withLock false
        activateUserDownloadsLocked()
    }

    private suspend fun activateUserDownloadsLocked(): Boolean {
        try {
            // A stuck external scheduler must not keep shutdown/another visible retry waiting
            // indefinitely. Ready library/playback state is published BEFORE this bounded step.
            withTimeout(10_000L) {
                platform.ensureDownloadScheduling()
                downloadCoverageAcknowledged.value = true
                downloads.start(DownloadActivation.USER_SESSION)
                // Foreground activation may restore OS-expired work, but preserves user pauses
                // and future retry deadlines. Native callers await their expiration barrier first.
                downloads.resumePending()
            }
            mutableDownloadRestriction.value = null
            return true
        } catch (cancelled: CancellationException) {
            downloadCoverageAcknowledged.value = false
            currentCoroutineContext().ensureActive()
            // Only the bounded child operation/local cancellation is converted to a restriction.
            // Real caller cancellation propagates; it is never a falsely successful activation.
            val failure = AppFailure(FailureCode.BACKGROUND_RESTRICTED, "download_activation_incomplete")
            mutableDownloadRestriction.value = failure
            fail(failure)
            return false
        } catch (error: Exception) {
            downloadCoverageAcknowledged.value = false
            val failure = failureOf(error)
            mutableDownloadRestriction.value = failure
            fail(failure)
            return false
        }
    }

    private suspend fun initializeLocked() {
        check(!closed)
        if (mutableInitialization.value is AppInitialization.Ready) return
        mutableInitialization.value = AppInitialization.Loading
        try {
            val snapshot = store.initialize().getOrThrow()
            acquisitionOwner.initialize()
            withContext(BlockingIo) { files.initialize() }
            artwork.initialize()
            mutableNavigation.value = AppNavigation.restore(snapshot)
            mutablePodcastDetails.value = PodcastDetailStatus(options = snapshot.shows.keys.associateWith { id ->
                val prefix = "podcast.options.$id."
                PodcastListOptions(
                    query = snapshot.navigation[prefix + "query"].orEmpty(),
                    filter = PodcastEpisodeFilter.entries.firstOrNull { it.name == snapshot.navigation[prefix + "filter"] } ?: PodcastEpisodeFilter.ALL,
                    sort = PodcastEpisodeSort.entries.firstOrNull { it.name == snapshot.navigation[prefix + "sort"] } ?: PodcastEpisodeSort.NEWEST_FIRST,
                )
            })
            playback.initialize().getOrThrow()
            effects.launch {
                // The canonical playback view is the only source for typed progress/checkpoints;
                // the legacy snapshot.progress remains a fallback for genuine schema2 history.
                // Every update is a fresh same-revision Room read barrier, not a merge of delayed maps.
                store.state.collect {
                    try { publishPodcastProgress(store.acquisition.playbackView()) }
                    catch (cancelled: CancellationException) { throw cancelled }
                    catch (error: Exception) { report(error) }
                }
            }
            effects.launch {
                for (action in actions) {
                    try { action() }
                    catch (cancelled: CancellationException) {
                        currentCoroutineContext().ensureActive()
                        fail(AppFailure(if (store.state.value.settings.offlineOnly) FailureCode.OFFLINE_POLICY else FailureCode.CANCELLED))
                    }
                    catch (error: Exception) { report(error) }
                }
            }
            effects.launch {
                for (signal in navigationWrites) persistNavigation()
            }
            effects.launch {
                downloads.lastFailure.filterNotNull().distinctUntilChanged().collect { fail(it) }
            }
            effects.launch {
                store.state.map { it.settings.offlineOnly }.distinctUntilChanged().collect { offline ->
                    if (offline) {
                        // Each network task also observes the policy and cancels its own transfer.
                        mutableSearch.update { it.copy(loading = false) }
                        mutableDiscovery.update { it.copy(loading = false) }
                    }
                }
            }
            mutableInitialization.value = AppInitialization.Ready
            effects.launch {
                // Offline-only readiness: prepares the stored player program after the first
                // frames so the first online play/download skips that cold work. No request is sent.
                delay(PLAYER_PROGRAM_PREWARM_DELAY_MS)
                // Desktop needs its already-installed helpers verified before a stored program can be
                // initialized; doing it here keeps that cost off the first tap. Never downloads.
                try { platform.warmUpMediaRuntime() }
                catch (cancelled: CancellationException) { throw cancelled }
                catch (_: Exception) { }
                platform.youtube.prewarm()
            }
            mutableNavigation.value.details.mapNotNull { it.collection }.distinctBy { it.id }.forEach { collection ->
                if (snapshot.settings.offlineOnly) mutableCollections.update { it + (collection.id to CollectionUiState(
                    collection, failure = AppFailure(FailureCode.OFFLINE_POLICY))) }
                else loadCollection(collection, false)
            }
            refreshStorage()
            // Cold launch is usable immediately from Room. Network discovery is an explicit
            // request from Listen/Search, never a dependency of opening a local library.
            navigationWrites.trySend(Unit)
            // Download coverage/activation failures are a typed feature restriction, not a failed
            // library bootstrap. The UI/action consumers above are already ready during the ACK.
            activateUserDownloadsLocked()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            val failure = failureOf(error)
            mutableInitialization.value = AppInitialization.Failed(failure)
            throw VeyraException(failure)
        }
    }

    /** User-confirmed restore only. The store verifies a backup and refuses future-schema downgrade. */
    fun restoreLibraryBackup() {
        if (closed) return
        effects.launch {
            lifecycleLock.withLock {
                if (closed || mutableInitialization.value !is AppInitialization.Failed ||
                    (store.status.value as? StoreStatus.Failed)?.failure?.code != FailureCode.RECOVERY_REQUIRED) return@withLock
                mutableInitialization.value = AppInitialization.Loading
                try {
                    diagnostics.trace(Component.DATABASE, RESTORE) {
                        store.recoverFromBackup().getOrThrow()
                        initializeLocked()
                    }
                } catch (cancelled: CancellationException) { throw cancelled }
                catch (error: Exception) { mutableInitialization.value = AppInitialization.Failed(failureOf(error)) }
            }
        }
    }

    /** Optional explicit software setup. Normal playback/download commands use the same native gate. */
    fun prepareMediaTools() = submit {
        if (mediaRuntimeJob?.isActive != true) mediaRuntimeJob = effects.launch {
            try { online { platform.prepareMediaRuntime() } }
            catch (cancelled: CancellationException) {
                currentCoroutineContext().ensureActive()
                fail(AppFailure(if (store.state.value.settings.offlineOnly) FailureCode.OFFLINE_POLICY else FailureCode.CANCELLED))
            }
            catch (error: Exception) { report(error) }
        }
    }

    fun cachedArtworkPath(mediaId: String): String? = artwork.cachedArtworkPath(mediaId)
    /** Emits when the set of locally cached covers changes. */
    val artworkUpdates: kotlinx.coroutines.flow.Flow<Unit> get() = artwork.cachedPaths.map { }
    fun dismissNotice(id: String) {
        mutableNotice.update { if (it?.id == id) null else it }
        mutableFailureNotices.update { notices -> notices.filterNot { it.id == id } }
    }

    fun selectDestination(destination: AppDestination) {
        mutableNavigation.update { it.copy(destination = destination, librarySection = if (destination == AppDestination.LIBRARY) LibrarySection.OVERVIEW else it.librarySection, details = emptyList(), playerOpen = false, queueOpen = false) }
        navigationWrites.trySend(Unit)
        diagnostics.record(Component.UI, NAVIGATE, phase = destination)
        if (destination == AppDestination.SETTINGS) refreshStorage()
    }

    /** Synchronous so a native Back handler can decide whether the OS should handle the event. */
    fun navigateBack(): Boolean {
        while (true) {
            val current = mutableNavigation.value
            if (!current.canGoBack) return false
            if (mutableNavigation.compareAndSet(current, current.back())) {
                navigationWrites.trySend(Unit)
                return true
            }
        }
    }

    fun onMusicAction(action: MusicUiAction) {
        if (action is MusicUiAction.Download || action is MusicUiAction.DownloadCollection ||
            action is MusicUiAction.ResumeDownload) {
            if (rejectUncoveredDownloadIntent()) return
            // Resolving the first result takes a network round trip; acknowledge the tap at once.
            if (action is MusicUiAction.Download) inform(TextKey.DownloadPreparing)
        }
        submit(action.diagnosticOperation()) { handleMusic(action) }
    }

    fun onPodcastAction(action: PodcastAction) {
        if (action is PodcastAction.Download || action is PodcastAction.ResumeDownload) {
            if (rejectUncoveredDownloadIntent()) return
            if (action is PodcastAction.Download) inform(TextKey.DownloadPreparing)
        }
        submit(action.diagnosticOperation()) { handlePodcast(action) }
    }

    private fun rejectUncoveredDownloadIntent(): Boolean {
        val restriction = mutableDownloadRestriction.value ?: return false
        // The action channel can be waiting on an unrelated long command. Reject at the actual
        // tap, not just when the consumer eventually executes after an intervening coverage ACK.
        diagnostics.record(Component.DOWNLOAD, DOWNLOAD, DiagnosticOutcome.REJECTED, failure = restriction.code)
        fail(restriction)
        return true
    }

    /** The physical executor's synchronous same-owner admission gate. */
    private fun requireDownloadOwnerAdmission() {
        if (closed || !downloadCoverageAcknowledged.value) {
            throw VeyraException(AppFailure(FailureCode.BACKGROUND_RESTRICTED, "download_coverage_unacknowledged"))
        }
    }

    /** Transform the latest transactional settings, never save a stale screen's whole settings. */
    fun changeSettings(transform: (AppSettings) -> AppSettings) = submit {
        store.update { it.copy(settings = transform(it.settings)) }.getOrThrow()
    }

    fun openLicenses() = navigate { it.open(AppDetail(DetailKind.LICENSES, "legal")) }

    fun refreshStorage() {
        if (closed) return
        effects.launch {
            try { mutableStorageBytes.value = diagnostics.trace(Component.STORAGE, STORAGE_USAGE) { files.bytesUsed() } }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (error: Exception) { report(error) }
        }
    }

    private fun submit(operation: DiagnosticOperation = SETTINGS, action: suspend () -> Unit) {
        val context = diagnostics.begin(Component.UI, operation)
        val perform: suspend () -> Unit = if (context == null) action else {
            { diagnostics.execute(Component.UI, operation, context, DiagnosticPhase.ACCEPTED, block = action) }
        }
        if (closed || mutableInitialization.value !is AppInitialization.Ready || actions.trySend(perform).isFailure) {
            diagnostics.end(Component.UI, operation, context, DiagnosticOutcome.REJECTED, FailureCode.INVALID_STATE)
            fail(AppFailure(FailureCode.INVALID_STATE))
        }
    }

    private fun navigate(transform: (AppNavigation) -> AppNavigation) {
        mutableNavigation.update(transform)
        navigationWrites.trySend(Unit)
    }

    private suspend fun persistNavigation() {
        try {
            persistNavigationOrThrow()
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (error: Exception) { report(error) }
    }

    private suspend fun persistNavigationOrThrow() {
        val values = mutableNavigation.value.persisted()
        diagnostics.trace(Component.DATABASE, NAVIGATE) {
            store.update { old -> old.copy(navigation = old.navigation.filterKeys { it.startsWith("podcast.options.") } + values) }.getOrThrow()
        }
    }

    private fun current(item: MediaItem): MediaItem = store.state.value.media[item.id] ?: item
    private fun context(item: MediaItem) = if (item.kind == MediaKind.EPISODE) QueueContext.PODCAST else QueueContext.MUSIC
    private suspend fun command(command: PlaybackCommand) { playback.dispatch(command).getOrThrow() }

    private suspend fun play(items: List<MediaItem>, shuffle: Boolean = false, startFromBeginning: Boolean = false) {
        require(items.isNotEmpty())
        val selected = items.map(::current)
        val selectedContext = context(selected.first())
        require(selected.all { context(it) == selectedContext })
        command(PlaybackCommand.Play(selectedContext, selected,
            shuffle = if (selectedContext == QueueContext.MUSIC) shuffle else false,
            startFromBeginning = startFromBeginning))
        cacheArtwork(selected)
    }

    /**
     * Explicit local validation of a retained FAILED physical job. The exact job id and
     * standalone/batch-member identity come from the paired persisted download projection; the
     * coordinator still rechecks the claim/asset/host/offline/native fences. The returned
     * AssetUse is not a playback grant.
     */
    private suspend fun validateRetainedDownload(downloadId: String, bindingIdValue: String,
        batchIdValue: String?, memberPositionValue: Int?, expectedIntentRevisionValue: Long?) {
        val presentation = downloads.acquisitionPresentation.value
        val view = presentation.view
        val state = view.acquisition
        if (view.snapshot.revision != state.libraryRevision) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_view_stale"))
        }
        val entry = downloadSurface(view.snapshot, presentation).entries.singleOrNull { it.id == downloadId }
            ?: throw VeyraException(AppFailure(FailureCode.NOT_FOUND))
        val bindingId = ExecutionBindingId(bindingIdValue)
        val mediaId = entry.mediaId?.takeIf { it.isNotBlank() }
        if (entry.origin == DownloadSurfaceOrigin.LEGACY || entry.status != DownloadStatus.FAILED ||
            !entry.hasOwnedBytes || entry.cleanupPending || entry.ready) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_evidence_mismatch"))
        }
        if (entry.origin == DownloadSurfaceOrigin.TYPED_CATALOGUE) {
            if (mediaId == null || entry.bindingId != bindingId.value) {
                throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_evidence_mismatch"))
            }
        } else if (entry.origin != DownloadSurfaceOrigin.TYPED_SOURCE || mediaId != null || entry.bindingId != null) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_evidence_mismatch"))
        }
        val targets = listOfNotNull(entry.retainedValidation) + entry.retainedValidationChoices
        val target = targets.singleOrNull { candidate ->
            candidate.jobId == downloadId && candidate.bindingId == bindingId.value &&
                candidate.batchId == batchIdValue && candidate.memberPosition == memberPositionValue &&
                candidate.expectedIntentRevision == expectedIntentRevisionValue
        } ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE,
            if (targets.isEmpty()) "retained_validation_target_unavailable" else "retained_validation_target_stale"))
        val execution = try {
            state.executionContext(bindingId)
        } catch (failure: VeyraException) {
            throw failure
        } catch (_: Exception) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_identity_missing"))
        }
        val producer = state.physicalDownloads[downloadId]?.producer as? PhysicalDownloadProducer.Typed
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_identity_mismatch"))
        if (producer.bindingId != bindingId || producer.recordingId != execution.recording.id ||
            execution.binding.subjectId != producer.subjectId || execution.binding.recordingId == null) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_identity_mismatch"))
        }
        when (val subject = execution.subject) {
            is ExecutableSubject.CatalogMedia -> {
                val captured = (execution.request.metadata as? MediaCapture)?.media
                if (entry.origin != DownloadSurfaceOrigin.TYPED_CATALOGUE ||
                    captured?.id != mediaId || subject.mediaId != mediaId || subject.id != producer.subjectId) {
                    throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_identity_mismatch"))
                }
            }
            is ExecutableSubject.SourceRecordingSubject -> {
                if (entry.origin != DownloadSurfaceOrigin.TYPED_SOURCE || subject.id != producer.subjectId ||
                    subject.recordingId != producer.recordingId) {
                    throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "retained_validation_identity_mismatch"))
                }
            }
        }
        // The shared owner performs the owned hash/native validation and atomic exact-use finish.
        // Its return is deliberately not consumed as playback/native authority. A batch member
        // is addressed by its exact batch/member/revision, never by first/newest claim.
        if (target.isBatchMember) {
            downloads.validateRetainedMemberAssetUse(DownloadBatchId(requireNotNull(target.batchId)),
                requireNotNull(target.memberPosition), requireNotNull(target.expectedIntentRevision), bindingId)
        } else {
            downloads.validateRetainedAssetUse(downloadId, bindingId)
        }
    }

    /**
     * A visible-app Resume action. NEEDS_FOREGROUND is a real foreground announcement
     * (`resumePending`) of the same host lifecycle that visibility activation uses; ordinary
     * paused/waiting-network jobs keep their existing serialized `resume(id)` path.
     */
    private suspend fun resumeDownload(downloadId: String) {
        val presentation = downloads.acquisitionPresentation.value
        val entry = downloadSurface(presentation.view.snapshot, presentation).entries
            .singleOrNull { it.id == downloadId }
        if (entry?.status == DownloadStatus.NEEDS_FOREGROUND) downloads.resumePending()
        else downloads.resume(downloadId)
    }

    /**
     * Exact podcast resume. Only a currently selected bound occurrence or an exact queued
     * occurrence naming the displayed legacy/current binding may be resumed; no fresh request or
     * online fallback is manufactured. Stale queue/occurrence identity fails closed.
     */
    private suspend fun resumeEpisode(mediaId: String, bindingIdValue: String?, occurrenceIdValue: String?,
        queueRevisionValue: Long?) {
        val view = store.acquisitionView()
        val queue = view.acquisition.queues[QueueContext.PODCAST]
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_queue_missing"))
        val occurrenceId = occurrenceIdValue?.takeIf { it.isNotBlank() }?.let(::ExecutionOccurrenceId)
        val occurrence = occurrenceId?.let(view.acquisition.occurrences::get)
        if (occurrenceId != null && occurrence == null) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_target_unavailable"))
        }
        if (occurrence != null) {
            val bindingId = bindingIdValue?.takeIf { it.isNotBlank() }
            val selected = try { PlaybackSelection.project(view, occurrence.id) } catch (_: Exception) { null }
            if (queueRevisionValue == null || queue.editRevision != queueRevisionValue ||
                occurrence.id !in queue.displayedOrder || occurrence.controlsMode != PlaybackControlsMode.PODCAST ||
                occurrence.selectionState != OccurrenceSelectionState.BOUND ||
                bindingId == null || occurrence.bindingId?.value != bindingId ||
                selected?.catalogMedia?.id != mediaId) {
                throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_target_unavailable"))
            }
            command(PlaybackCommand.ResumeOccurrence(QueueContext.PODCAST, queue.editRevision,
                occurrence.id, occurrence.bindingId))
            return
        }
        // Compatibility for a caller that carries only the exact legacy binding. The binding must
        // still resolve to exactly one displayed occurrence for this media/context, never a newest
        // same-media or current-MUSIC substitute.
        val bindingId = bindingIdValue?.takeIf { it.isNotBlank() }
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_target_unavailable"))
        if (queueRevisionValue != null && queue.editRevision != queueRevisionValue) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_target_unavailable"))
        }
        val matches = queue.displayedOrder.mapNotNull(view.acquisition.occurrences::get).filter { candidate ->
            candidate.controlsMode == PlaybackControlsMode.PODCAST &&
                candidate.selectionState == OccurrenceSelectionState.BOUND &&
                candidate.bindingId?.value == bindingId &&
                runCatching { PlaybackSelection.project(view, candidate.id).catalogMedia?.id }.getOrNull() == mediaId
        }
        val target = matches.singleOrNull()
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "resume_target_unavailable"))
        command(PlaybackCommand.ResumeOccurrence(QueueContext.PODCAST, queue.editRevision,
            target.id, target.bindingId))
    }

    /**
     * Explicit saved-R1 play. The UI supplies only the visible media identity and the exact
     * binding ID from a ready download row. All authority is revalidated here against one paired
     * canonical download view: the binding's subject/request/receipt/recording must name this
     * media, an exact R1 AssetUse must exist, and the same current-process verified state must
     * still be ready. A fresh Play/R2 is never substituted; stale readiness fails closed.
     */
    private suspend fun playSaved(item: MediaItem, bindingIdValue: String) {
        // The saved view is a snapshot; an unrelated library write (artwork caching, for example)
        // between reading it and the admission CAS makes it stale without making the request
        // wrong. A refused admission writes nothing, so wait for the next consistent view and
        // revalidate everything from it, a bounded number of times.
        repeat(STALE_CATALOGUE_ATTEMPTS - 1) {
            val seen = downloads.acquisitionPresentation.value.view.snapshot.revision
            try {
                return playSavedOnce(item, bindingIdValue)
            } catch (failure: VeyraException) {
                if (!failure.isStaleCatalogue() && failure.failure.detail != "saved_recording_view_stale") throw failure
                withTimeoutOrNull(2_000) {
                    downloads.acquisitionPresentation.first { presentation ->
                        presentation.view.snapshot.revision != seen &&
                            presentation.view.snapshot.revision == presentation.view.acquisition.libraryRevision
                    }
                }
            }
        }
        playSavedOnce(item, bindingIdValue)
    }

    private suspend fun playSavedOnce(item: MediaItem, bindingIdValue: String) {
        val media = store.state.value.media[item.id]
            ?: throw VeyraException(AppFailure(FailureCode.NOT_FOUND))
        val bindingId = ExecutionBindingId(bindingIdValue)
        val presentation = downloads.acquisitionPresentation.value
        val view = presentation.view
        val state = view.acquisition
        if (view.snapshot.revision != state.libraryRevision) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_view_stale"))
        }
        val execution = try {
            state.executionContext(bindingId)
        } catch (failure: VeyraException) {
            throw failure
        } catch (_: Exception) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_identity_missing"))
        }
        val captured = (execution.request.metadata as? MediaCapture)?.media
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_not_catalogue"))
        val subject = execution.subject as? ExecutableSubject.CatalogMedia
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_subject_mismatch"))
        if (captured.id != media.id || captured.kind != media.kind ||
            subject.mediaId != media.id || execution.binding.subjectId != subject.id ||
            execution.binding.origin != ExecutionBindingOrigin.TYPED || execution.binding.recordingId == null) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_identity_mismatch"))
        }
        if (!acquisitionOwner.hasVerifiedLocal(view, presentation.states, bindingId)) {
            throw VeyraException(AppFailure(
                if (view.snapshot.settings.offlineOnly) FailureCode.OFFLINE_POLICY else FailureCode.INVALID_STATE,
                "saved_recording_not_verified"))
        }
        val mode = if (media.kind == MediaKind.EPISODE) PlaybackControlsMode.PODCAST else PlaybackControlsMode.MUSIC
        val context = if (mode == PlaybackControlsMode.PODCAST) QueueContext.PODCAST else QueueContext.MUSIC
        val queue = state.queues[context]
            ?: throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "saved_recording_queue_missing"))
        val existing = queue.displayedOrder.asSequence()
            .mapNotNull(state.occurrences::get)
            .firstOrNull { occurrence ->
                occurrence.controlsMode == mode && (
                    occurrence.bindingId == bindingId ||
                        (occurrence.bindingId == null && occurrence.requestId == execution.request.id &&
                            occurrence.selectionState == OccurrenceSelectionState.PENDING)
                    )
            }
        if (existing != null) {
            command(PlaybackCommand.ResumeOccurrence(context, queue.editRevision, existing.id,
                expectedBindingId = existing.bindingId?.let { bindingId }, localOnly = true))
        } else {
            // A new occurrence for the SAME accepted request/outcome; resolution attaches R1,
            // never a new title capture. One atomic queue admission+activation, no arbitrary ID.
            val prepared = acquisitionOwner.admissions.single(execution.request, mode,
                expectedCatalogRevision = view.snapshot.revision)
            command(PlaybackCommand.AdmitAcquisition(prepared, context, queue.editRevision,
                QueueAdmissionOperation.REPLACE, activate = true,
                startOccurrenceId = prepared.occurrences.single().id, localOnly = true))
        }
        cacheArtwork(listOf(media))
    }

    private fun download(item: MediaItem, parent: DiagnosticContext?): Deferred<Boolean> {
        // Freeze the ACTUAL displayed catalogue row at the action boundary. Never refresh it from
        // the store here: a metadata update between tap and admission must not silently replace
        // the complete title/query the user saw and requested.
        val tapped = item.copy()
        val typed = playback.state.value.currentSelection?.takeIf {
            it.catalogMedia?.id == tapped.id && it.requestId != null && it.bindingId != null
        }
        val legacyBindingId = playback.state.value.executionBinding?.takeIf { it.mediaId == tapped.id }?.id
        return downloadEffect(DOWNLOAD, parent, requiresCoverage = true) {
            // Removal or a changed source identity is a stale row, rejected before source I/O.
            // Same-identity metadata edits are not a rebase: the displayed inputs stay frozen.
            requireTapCurrent(tapped)
            val id = if (typed != null) {
                downloads.enqueueAccepted(requireNotNull(typed.requestId), requireNotNull(typed.bindingId)) {
                    requireTapCurrent(tapped)
                }
            } else if (legacyBindingId != null) {
                // Genuine migrated schema2 playback receipt; no new title query is invented.
                downloads.enqueue(tapped, reuseBindingId = legacyBindingId)
            } else {
                val selectedMedia = selectExistingMedia(tapped)
                downloads.enqueueAccepted(selectedMedia.first, selectedMedia.second) { requireTapCurrent(tapped) }
            }
            // The commit is authoritative, but the screen consumes asynchronous projections.
            // Wait for the exact row before telling the user where to find it.
            val visible = withTimeoutOrNull(5_000) {
                combine(downloads.presentation, downloads.acquisitionPresentation) { snapshot, presentation ->
                    downloadSurface(snapshot, presentation).entries.any { it.id == id }
                }.first { it }
            }
            if (visible != true) throw VeyraException(AppFailure(FailureCode.RECOVERY_REQUIRED, "download_admission_not_visible"))
            diagnostics.record(Component.DOWNLOAD, DOWNLOAD, phase = DiagnosticPhase.ACCEPTED,
                context = currentCoroutineContext()[DiagnosticContext], link = diagnostics.downloadKey(id))
            cacheArtwork(listOf(tapped))
            tapped.showId?.let { id -> store.state.value.shows[id]?.let { cacheArtwork(emptyList(), listOf(it)) } }
        }
    }

    private suspend fun selectExistingMedia(item: MediaItem): Pair<AcquisitionRequestId, ExecutionBindingId> {
        // An unrelated library write (artwork caching) between the read and the capture CAS only
        // makes the read stale; the refused capture wrote nothing, so re-read and revalidate.
        val captured = retryingStaleCatalogue {
            val view = store.acquisitionView()
            val current = view.snapshot.media[item.id]
                ?: throw VeyraException(AppFailure(FailureCode.RECOVERY_REQUIRED, "download_acquisition_selection_required"))
            if (current.kind != item.kind || current.source.provider != item.source.provider ||
                current.source.canonicalId != item.source.canonicalId) {
                throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "download_catalog_identity_changed"))
            }
            // Freeze the displayed immutable metadata itself, not the newer catalogue row. The
            // expected-revision admission is the same-owner transaction check; the complete-title
            // query is exactly what the user tapped even if an unrelated metadata edit landed.
            acquisition.capture(acquisitionOwner.captures.media(item, view.snapshot).metadata,
                expectedCatalogRevision = view.snapshot.revision)
        }
        if (captured.request.completeTitle != item.title ||
            (captured.request.metadata as? MediaCapture)?.media?.id != item.id) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "download_catalog_capture_required"))
        }
        val resolved = acquisition.resolve(captured.request.id)
        val accepted = resolved as? AcquisitionResolution.Accepted
            ?: throw VeyraException(AppFailure(FailureCode.RECOVERY_REQUIRED, "download_acquisition_selection_incomplete"))
        val single = accepted.record.outcome as? AcquisitionOutcome.Single
            ?: throw VeyraException(AppFailure(FailureCode.UNSUPPORTED_SOURCE, "download_first_result_not_executable"))
        if ((accepted.record.request.metadata as? MediaCapture)?.media?.id != item.id) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "download_catalog_capture_required"))
        }
        return accepted.record.request.id to single.bindingId
    }

    /**
     * Synchronous admission check for the frozen displayed row. Only catalogue identity/removal
     * invalidates it; a later title/artwork metadata edit must not rebase or cancel the accepted
     * immutable request, and unrelated navigation/settings writes are irrelevant.
     */
    private fun requireTapCurrent(item: MediaItem) {
        val current = store.state.value.media[item.id]
        if (current == null || current.kind != item.kind || current.source.provider != item.source.provider ||
            current.source.canonicalId != item.source.canonicalId) {
            throw VeyraException(AppFailure(FailureCode.INVALID_STATE, "download_action_stale"))
        }
    }

    /**
     * The coordinator serializes durable intents, then releases its command lock before slow
     * native/file cleanup. Enter that ordering point immediately, but never make playback,
     * navigation or an offline-policy change wait for a download's release/validation barrier.
     */
    private suspend fun controlDownload(operation: DiagnosticOperation, downloadId: String, requiresCoverage: Boolean = false,
        action: suspend () -> Unit): Deferred<Boolean> =
        downloadEffect(operation, currentCoroutineContext()[DiagnosticContext], requiresCoverage, downloadId, action)

    private fun downloadEffect(operation: DiagnosticOperation, parent: DiagnosticContext?, requiresCoverage: Boolean = false,
        downloadId: String? = null, action: suspend () -> Unit): Deferred<Boolean> =
        effects.async(parent ?: EmptyCoroutineContext, start = CoroutineStart.UNDISPATCHED) {
        try {
            // This synchronous check precedes the coordinator's first suspension/admission point.
            // NEVER await ensureDownloadScheduling here: Pause/Cancel could overtake that wait
            // and a late ACK would resurrect the older enqueue/resume action.
            diagnostics.trace(Component.DOWNLOAD, operation, link = downloadId?.let(diagnostics::downloadKey)) {
                if (requiresCoverage) mutableDownloadRestriction.value?.let { throw VeyraException(it) }
                action()
            }
            true
        }
        catch (cancelled: CancellationException) {
            currentCoroutineContext().ensureActive()
            fail(AppFailure(if (store.state.value.settings.offlineOnly) FailureCode.OFFLINE_POLICY else FailureCode.CANCELLED))
            false
        }
        catch (error: Exception) { report(error); false }
    }

    private suspend fun removeDownload(id: String) {
        // Durable intent is written by downloads first. Its beforePhysicalDelete callback waits
        // for the authoritative controller's native file-release barrier before removing bytes.
        downloads.remove(id)
        refreshStorage()
    }

    private suspend fun handleMusic(action: MusicUiAction) {
        when (action) {
            is MusicUiAction.SearchChanged -> {
                searchJob?.cancel()
                val provider = if (action.kind == SearchKind.PODCASTS) SourceProvider.RSS
                    else action.provider.takeUnless { it == SourceProvider.RSS || it == SourceProvider.LOCAL } ?: SourceProvider.YOUTUBE
                mutableSearch.update { SearchUiState(action.query, action.scope, action.kind, provider,
                    requestGeneration = it.requestGeneration + 1, focusRequest = it.focusRequest) }
            }
            MusicUiAction.RunSearch -> runSearch(false)
            MusicUiAction.LoadMoreSearch -> runSearch(true)
            is MusicUiAction.Discover -> discover(action.provider, false)
            MusicUiAction.ExploreMusic -> {
                navigate { it.copy(destination = AppDestination.LISTEN, details = emptyList(), playerOpen = false, queueOpen = false) }
                val discovery = mutableDiscovery.value
                if (!discovery.loaded && !discovery.loading && !store.state.value.settings.offlineOnly) discover(discovery.provider, false)
                mutableDiscovery.update { it.copy(revealRequest = discovery.revealRequest + 1) }
            }
            MusicUiAction.ExplorePodcasts ->
                navigate { it.copy(destination = AppDestination.PODCASTS, details = emptyList(), playerOpen = false, queueOpen = false) }
            MusicUiAction.LoadMoreDiscovery -> discover(mutableDiscovery.value.provider, true)
            is MusicUiAction.OpenSearch -> {
                navigate { it.copy(destination = AppDestination.SEARCH, details = emptyList(), playerOpen = false, queueOpen = false) }
                if (mutableSearch.value.kind != action.kind) {
                    searchJob?.cancel()
                    mutableSearch.update { SearchUiState(it.query, it.scope, action.kind,
                        if (action.kind == SearchKind.PODCASTS) SourceProvider.RSS
                        else it.provider.takeUnless { provider -> provider == SourceProvider.RSS } ?: SourceProvider.YOUTUBE,
                        requestGeneration = it.requestGeneration + 1, focusRequest = it.focusRequest) }
                }
                // Every explicit "search" (Ctrl/Cmd+K, the Home search box) puts the caret in the field.
                mutableSearch.update { it.copy(focusRequest = it.focusRequest + 1) }
            }
            is MusicUiAction.OpenLibrary -> navigate { it.copy(destination = AppDestination.LIBRARY,
                librarySection = action.section, details = emptyList(), playerOpen = false, queueOpen = false) }
            is MusicUiAction.OpenPlaylist -> navigate { it.open(AppDetail(DetailKind.PLAYLIST, action.playlistId)) }
            is MusicUiAction.OpenCollection -> {
                navigate { it.open(AppDetail(DetailKind.COLLECTION, action.collection.id, action.collection)) }
                loadCollection(action.collection, false)
            }
            is MusicUiAction.OpenMedia -> {
                rememberPage(SourcePage(items = listOf(action.item)))
                navigate { it.open(AppDetail(if (action.item.kind == MediaKind.EPISODE) DetailKind.EPISODE else DetailKind.TRACK, action.item.id)) }
                cacheArtwork(listOf(action.item))
            }
            is MusicUiAction.OpenShow -> {
                rememberPage(SourcePage(shows = listOf(action.show)))
                openShow(action.show.id)
            }
            MusicUiAction.NavigateBack -> navigateBack()
            MusicUiAction.ClosePlayer -> navigate { it.copy(playerOpen = false, queueOpen = false) }
            MusicUiAction.RefreshCollection -> mutableNavigation.value.detail?.collection?.let { loadCollection(it, false) }
            MusicUiAction.LoadMoreCollection -> mutableNavigation.value.detail?.collection?.let { loadCollection(it, true) }
            MusicUiAction.ImportAudio -> fail(AppFailure(FailureCode.UNSUPPORTED_SOURCE))
            is MusicUiAction.Play -> play(listOf(action.item))
            is MusicUiAction.PlaySaved -> playSaved(action.item, action.bindingId)
            is MusicUiAction.ValidateRetainedDownload -> validateRetainedDownload(action.downloadId, action.bindingId,
                action.batchId, action.memberPosition, action.expectedIntentRevision)
            is MusicUiAction.PlayCollection -> play(action.items, action.shuffle)
            is MusicUiAction.EnqueueCollection -> {
                require(action.items.isNotEmpty())
                val selected = action.items.map(::current)
                require(selected.all { context(it) == context(selected.first()) })
                command(PlaybackCommand.Enqueue(context(selected.first()), selected))
            }
            is MusicUiAction.SetFavorites -> editLibrary { old ->
                val music = action.items.filter { it.kind == MediaKind.MUSIC }.map { it.id }.toSet()
                val episodes = action.items.filter { it.kind == MediaKind.EPISODE }.map { it.id }.toSet()
                old.copy(media = mergeMedia(old.media, action.items),
                    favoriteIds = if (action.favorite) old.favoriteIds + music else old.favoriteIds - music,
                    savedEpisodeIds = if (action.favorite) old.savedEpisodeIds + episodes else old.savedEpisodeIds - episodes)
            }
            is MusicUiAction.ToggleFavorite -> editLibrary { old ->
                val item = old.media[action.item.id] ?: action.item
                old.copy(media = old.media + (item.id to item),
                    favoriteIds = if (item.kind == MediaKind.MUSIC) old.favoriteIds.toggled(item.id) else old.favoriteIds,
                    savedEpisodeIds = if (item.kind == MediaKind.EPISODE) old.savedEpisodeIds.toggled(item.id) else old.savedEpisodeIds)
            }
            is MusicUiAction.Enqueue -> command(PlaybackCommand.Enqueue(context(action.item), listOf(current(action.item)),
                if (action.playNext) EnqueuePosition.NEXT else EnqueuePosition.END))
            is MusicUiAction.CreatePlaylist -> {
                require(action.name.isNotBlank() && action.name.length <= 500)
                val id = newEntityId("playlist")
                editLibrary { old ->
                    val item = action.initialItem?.let { old.media[it.id] ?: it }
                    old.copy(media = if (item == null) old.media else old.media + (item.id to item),
                        playlists = old.playlists + Playlist(id, action.name.trim(),
                            item?.let { listOf(PlaylistEntry(newEntityId(), it.id)) }.orEmpty(), clock.epochMs(), clock.epochMs()))
                }
                if (action.openAfter) navigate { it.open(AppDetail(DetailKind.PLAYLIST, id)) }
            }
            is MusicUiAction.AddAllToPlaylist -> editLibrary { old ->
                require(old.playlists.any { it.id == action.playlistId })
                val items = action.items.filter { it.kind == MediaKind.MUSIC }.distinctBy { it.id }
                old.copy(media = mergeMedia(old.media, items), playlists = old.playlists.map { playlist ->
                    if (playlist.id != action.playlistId) playlist else {
                        val present = playlist.entries.mapTo(mutableSetOf()) { it.mediaId }
                        val added = items.filter { it.id !in present }.map { PlaylistEntry(newEntityId(), it.id) }
                        if (added.isEmpty()) playlist else playlist.copy(entries = playlist.entries + added, updatedEpochMs = clock.epochMs())
                    }
                })
            }
            is MusicUiAction.RenamePlaylist -> editLibrary { old ->
                require(action.name.isNotBlank() && action.name.length <= 500)
                require(old.playlists.any { it.id == action.playlistId })
                old.copy(playlists = old.playlists.map { if (it.id == action.playlistId) it.copy(name = action.name.trim(), updatedEpochMs = clock.epochMs()) else it })
            }
            is MusicUiAction.DeletePlaylist -> editLibrary { old -> old.copy(playlists = old.playlists.filterNot { it.id == action.playlistId }) }
            is MusicUiAction.AddToPlaylist -> editLibrary { old ->
                require(old.playlists.any { it.id == action.playlistId })
                old.copy(media = mergeMedia(old.media, listOf(action.item)), playlists = old.playlists.map { playlist ->
                    if (playlist.id != action.playlistId || (!action.allowDuplicate && playlist.entries.any { it.mediaId == action.item.id })) playlist
                    else playlist.copy(entries = playlist.entries + PlaylistEntry(newEntityId(), action.item.id), updatedEpochMs = clock.epochMs())
                })
            }
            is MusicUiAction.RemovePlaylistEntry -> editLibrary { old -> old.copy(playlists = old.playlists.map {
                if (it.id == action.playlistId) it.copy(entries = it.entries.filterNot { entry -> entry.id == action.entryId }, updatedEpochMs = clock.epochMs()) else it
            }) }
            is MusicUiAction.MovePlaylistEntry -> editLibrary { old -> old.copy(playlists = old.playlists.map { playlist ->
                if (playlist.id != action.playlistId) playlist else {
                    val entries = playlist.entries.toMutableList()
                    val from = entries.indexOfFirst { it.id == action.entryId }
                    require(from >= 0 && action.toIndex in entries.indices)
                    entries.add(action.toIndex, entries.removeAt(from))
                    playlist.copy(entries = entries, updatedEpochMs = clock.epochMs())
                }
            }) }
            MusicUiAction.UndoLibrary -> {
                val undo = undoLibrary.value ?: return
                // The receipt is opaque and post-COMMIT. It never reconstructs hidden typed
                // lineage from a projected snapshot and never infers ABA from equal UI values.
                store.undoCatalogLibrary(undo)
                undoLibrary.value = null
            }
            is MusicUiAction.Download -> download(action.item, currentCoroutineContext()[DiagnosticContext]).let { started ->
                effects.launch { if (started.await()) inform(TextKey.DownloadStarted) }
            }
            is MusicUiAction.DownloadCollection -> {
                val parent = currentCoroutineContext()[DiagnosticContext]
                val pending = action.items.distinctBy { it.id }.map { download(it, parent) }
                effects.launch { if (pending.isNotEmpty() && pending.awaitAll().all { it }) inform(TextKey.DownloadsQueued) }
            }
            is MusicUiAction.PauseDownload -> controlDownload(DOWNLOAD_PAUSE, action.downloadId) { downloads.pause(action.downloadId) }
            is MusicUiAction.ResumeDownload -> controlDownload(DOWNLOAD_RESUME, action.downloadId, requiresCoverage = true) { resumeDownload(action.downloadId) }
            is MusicUiAction.CancelDownload -> controlDownload(DOWNLOAD_CANCEL, action.downloadId) { downloads.cancel(action.downloadId) }
            is MusicUiAction.RemoveDownload -> controlDownload(DOWNLOAD_REMOVE, action.downloadId) { removeDownload(action.downloadId) }
            MusicUiAction.ManageStorage -> selectDestination(AppDestination.SETTINGS)
            MusicUiAction.OpenPlayer -> navigate { it.copy(playerOpen = true, queueOpen = false) }
            is MusicUiAction.OpenQueue -> navigate { it.copy(queueOpen = true, viewedQueue = action.context ?: playback.state.value.activeContext) }
            is MusicUiAction.ViewQueue -> {
                navigate { it.copy(viewedQueue = action.context) }
                command(PlaybackCommand.SelectContext(action.context))
            }
            is MusicUiAction.PlayQueueEntry -> command(PlaybackCommand.PlayEntry(action.context, action.entryId))
            MusicUiAction.TogglePlayPause -> command(PlaybackCommand.PlayPause)
            MusicUiAction.Previous -> command(PlaybackCommand.Previous)
            MusicUiAction.Next -> command(PlaybackCommand.Next)
            is MusicUiAction.Seek -> command(PlaybackCommand.Seek(action.positionMs, action.expectedEntryId,
                action.expectedGeneration))
            is MusicUiAction.Skip -> {
                command(PlaybackCommand.SkipBy(action.milliseconds, action.expectedEntryId, action.expectedGeneration))
            }
            is MusicUiAction.SetShuffle -> command(PlaybackCommand.SetShuffle(action.enabled))
            is MusicUiAction.SetRepeat -> command(PlaybackCommand.SetRepeat(action.mode))
            is MusicUiAction.SetSpeed -> {
                command(PlaybackCommand.SetRate(action.rate, action.forThisShow))
            }
            is MusicUiAction.SetSleepMinutes -> { require(action.minutes in 1..1440); command(PlaybackCommand.SleepDuration(action.minutes * 60_000L)) }
            MusicUiAction.SleepAtEpisodeEnd -> command(PlaybackCommand.SleepAtEndOfEpisode)
            MusicUiAction.ClearSleepTimer -> command(PlaybackCommand.CancelSleepTimer)
            is MusicUiAction.MoveQueueEntry -> command(PlaybackCommand.Move(action.context, action.entryId, action.toIndex))
            is MusicUiAction.RemoveQueueEntry -> command(PlaybackCommand.Remove(action.context, action.entryId))
            is MusicUiAction.ClearQueue -> command(PlaybackCommand.ClearUpcoming(action.context))
            is MusicUiAction.UndoQueue -> command(PlaybackCommand.UndoQueueEdit(action.context))
            is MusicUiAction.OpenSourcePage -> openExternalInBackground(action.url)
        }
    }

    private fun publishPodcastProgress(view: PlaybackAcquisitionView?) {
        val projection = podcastProgressView(view)
        mutablePodcastProgress.value = projection
        mutablePodcasts.update { it.copy(progressView = projection) }
    }

    /**
     * Podcast Start Over is an existing-episode restart, not a fresh catalogue lookup. Only the
     * exact CURRENT bound occurrence for this episode may be reactivated; otherwise preserve the
     * established fresh Play admission, and let a stale queue CAS fail truthfully rather than
     * silently recapturing a different request.
     */
    private suspend fun restartCurrentPodcast(mediaId: String): Boolean {
        val state = playback.state.value
        val selection = state.currentSelection ?: return false
        if (state.activeContext != QueueContext.PODCAST || selection.controlsMode != PlaybackControlsMode.PODCAST ||
            selection.catalogMedia?.id != mediaId || selection.selectionState != OccurrenceSelectionState.BOUND) return false
        val bindingId = selection.bindingId ?: return false
        val queue = store.acquisitionView().acquisition.queues.getValue(QueueContext.PODCAST)
        if (queue.currentOccurrenceId != selection.occurrenceId) return false
        command(PlaybackCommand.PlayOccurrence(QueueContext.PODCAST, queue.editRevision,
            selection.occurrenceId, bindingId, startFromBeginning = true))
        return true
    }

    private suspend fun handlePodcast(action: PodcastAction) {
        when (action) {
            PodcastAction.FindPodcasts -> handleMusic(MusicUiAction.OpenSearch(SearchKind.PODCASTS))
            PodcastAction.OpenAddFeed -> mutablePodcasts.update { it.copy(addFeed = AddPodcastFeedUiState()) }
            PodcastAction.DismissAddFeed -> { feedJob?.cancel(); mutablePodcasts.update { it.copy(addFeed = null) } }
            is PodcastAction.FeedUrlChanged -> mutablePodcasts.update { it.copy(addFeed = (it.addFeed ?: AddPodcastFeedUiState()).copy(url = action.url, failure = null)) }
            is PodcastAction.SubmitFeed -> addFeed(action.url)
            PodcastAction.RefreshShows -> refreshFollowedShows()
            is PodcastAction.RefreshShow -> refreshShow(action.showId)
            is PodcastAction.OpenShow -> openShow(action.showId)
            is PodcastAction.OpenEpisode -> navigate { it.open(AppDetail(DetailKind.EPISODE, action.mediaId)) }
            PodcastAction.NavigateBack -> navigateBack()
            is PodcastAction.SetFollowed -> {
                store.update { old -> require(action.showId in old.shows); old.copy(followedShowIds =
                    if (action.followed) old.followedShowIds + action.showId else old.followedShowIds - action.showId) }.getOrThrow()
                store.state.value.shows[action.showId]?.let { cacheArtwork(emptyList(), listOf(it)) }
                if (action.followed && !store.state.value.settings.offlineOnly) refreshShow(action.showId)
            }
            is PodcastAction.SetShowListOptions -> {
                store.update { old ->
                    require(action.showId in old.shows)
                    val prefix = "podcast.options.${action.showId}."
                    old.copy(navigation = old.navigation + mapOf(prefix + "query" to action.options.query,
                        prefix + "filter" to action.options.filter.name, prefix + "sort" to action.options.sort.name))
                }.getOrThrow()
                mutablePodcastDetails.update { it.copy(options = it.options + (action.showId to action.options)) }
            }
            is PodcastAction.PlayEpisode -> play(listOf(episode(action.mediaId)))
            is PodcastAction.ResumeEpisode -> resumeEpisode(action.mediaId, action.bindingId,
                action.occurrenceId, action.expectedQueueRevision)
            is PodcastAction.PlaySavedEpisode -> playSaved(episode(action.mediaId), action.bindingId)
            is PodcastAction.ValidateRetainedDownload -> validateRetainedDownload(action.downloadId, action.bindingId,
                action.batchId, action.memberPosition, action.expectedIntentRevision)
            is PodcastAction.StartOver -> if (!restartCurrentPodcast(action.mediaId)) {
                play(listOf(episode(action.mediaId)), startFromBeginning = true)
            }
            is PodcastAction.SetPlayed -> command(PlaybackCommand.MarkPlayed(action.mediaId, action.played))
            is PodcastAction.SetSaved -> store.update { old ->
                require(old.media[action.mediaId]?.kind == MediaKind.EPISODE)
                old.copy(savedEpisodeIds = if (action.saved) old.savedEpisodeIds + action.mediaId else old.savedEpisodeIds - action.mediaId)
            }.getOrThrow().let { }
            is PodcastAction.PlayNext -> command(PlaybackCommand.Enqueue(QueueContext.PODCAST, listOf(episode(action.mediaId)), EnqueuePosition.NEXT))
            is PodcastAction.AddToEnd -> command(PlaybackCommand.Enqueue(QueueContext.PODCAST, listOf(episode(action.mediaId))))
            PodcastAction.OpenQueue -> navigate { it.copy(queueOpen = true, viewedQueue = QueueContext.PODCAST) }
            is PodcastAction.Download -> download(episode(action.mediaId), currentCoroutineContext()[DiagnosticContext]).let { started ->
                effects.launch { if (started.await()) inform(TextKey.DownloadStarted) }
            }
            is PodcastAction.PauseDownload -> controlDownload(DOWNLOAD_PAUSE, action.downloadId) { downloads.pause(action.downloadId) }
            is PodcastAction.ResumeDownload -> controlDownload(DOWNLOAD_RESUME, action.downloadId, requiresCoverage = true) { resumeDownload(action.downloadId) }
            is PodcastAction.CancelDownload -> controlDownload(DOWNLOAD_CANCEL, action.downloadId) { downloads.cancel(action.downloadId) }
            is PodcastAction.RemoveDownload -> controlDownload(DOWNLOAD_REMOVE, action.downloadId) { removeDownload(action.downloadId) }
            is PodcastAction.OpenPublisher -> openExternalInBackground(action.url)
        }
    }

    private fun episode(id: String): MediaItem = store.state.value.media[id]?.takeIf { it.kind == MediaKind.EPISODE }
        ?: throw VeyraException(AppFailure(FailureCode.NOT_FOUND))

    private suspend fun editLibrary(transform: (AppSnapshot) -> AppSnapshot) {
        val edit = store.editCatalogLibrary(transform)
        val undo = edit.undo
        if (undo != null && store.catalogLibraryUndoAvailability.value.accepts(undo)) undoLibrary.value = undo
    }

    private fun source(provider: SourceProvider): MediaSource = when (provider) {
        SourceProvider.YOUTUBE -> platform.youtube
        SourceProvider.RSS -> podcastsSource
        SourceProvider.COMMONS -> commonsSource
        SourceProvider.LOCAL -> throw VeyraException(AppFailure(FailureCode.UNSUPPORTED_SOURCE))
    }

    private suspend fun runSearch(more: Boolean) {
        val request = mutableSearch.value
        if (request.scope == SearchScope.LIBRARY) { mutableSearch.update { it.copy(searched = true, loading = false) }; return }
        if (request.loading || (more && request.page.nextPageToken == null)) return
        searchJob?.cancel()
        val generation = request.requestGeneration + 1
        mutableSearch.update { it.copy(loading = true, failure = null, searched = true,
            page = if (more) it.page else SourcePage(), requestGeneration = generation) }
        val parent = currentCoroutineContext()[DiagnosticContext]
        searchJob = effects.launch(parent ?: EmptyCoroutineContext) {
            try {
                val page = diagnostics.trace(Component.NETWORK, SEARCH, phase = request.kind) { online {
                    when (request.kind) {
                        SearchKind.PODCASTS -> podcastsSource.search(request.query)
                        SearchKind.MUSIC -> source(request.provider).search(request.query, if (more) request.page.nextPageToken else null)
                        SearchKind.ALL -> {
                            if (more) source(request.provider).search(request.query, request.page.nextPageToken)
                            else searchAll(request)
                        }
                    }
                } }
                currentCoroutineContext().ensureActive()
                if (mutableSearch.value.requestGeneration != generation) return@launch
                rememberPage(page)
                mutableSearch.update { current ->
                    if (current.requestGeneration != generation) current else current.copy(loading = false,
                        page = if (more) mergePages(request.page, page) else page, failure = null)
                }
                diagnostics.record(Component.UI, SEARCH, context = parent, failure = page.notice?.code,
                    phase = when { page.notice != null -> DiagnosticPhase.PARTIAL; page.items.isEmpty() && page.shows.isEmpty() -> DiagnosticPhase.EMPTY; else -> request.kind },
                    value = (page.items.size + page.shows.size).toLong(), generation = generation)
                cacheArtwork(page.items, page.shows)
            } catch (cancelled: CancellationException) {
                mutableSearch.update { current ->
                    if (current.requestGeneration != generation) current else current.copy(loading = false,
                        failure = if (store.state.value.settings.offlineOnly) AppFailure(FailureCode.OFFLINE_POLICY) else current.failure)
                }
                throw cancelled
            } catch (error: Exception) {
                mutableSearch.update { current ->
                    if (current.requestGeneration != generation) current else current.copy(loading = false, failure = failureOf(error))
                }
            }
        }
    }

    private suspend fun searchAll(request: SearchUiState): SourcePage = coroutineScope {
        suspend fun search(source: MediaSource): Result<SourcePage> = try { Result.success(source.search(request.query)) }
        catch (cancelled: CancellationException) { throw cancelled }
        catch (error: Exception) { Result.failure(error) }
        val music = async { search(source(request.provider)) }
        val podcasts = async { search(podcastsSource) }
        val musicResult = music.await()
        val podcastResult = podcasts.await()
        if (musicResult.isFailure && podcastResult.isFailure) musicResult.getOrThrow()
        val musicPage = musicResult.getOrNull() ?: SourcePage()
        val podcastPage = podcastResult.getOrNull() ?: SourcePage()
        mergePages(musicPage, podcastPage).copy(nextPageToken = musicPage.nextPageToken,
            notice = musicResult.exceptionOrNull()?.let(::failureOf) ?: podcastResult.exceptionOrNull()?.let(::failureOf)
                ?: podcastPage.notice ?: musicPage.notice)
    }

    private suspend fun discover(provider: SourceProvider, more: Boolean) {
        val before = mutableDiscovery.value
        if (more && (before.loading || before.page.nextPageToken == null)) return
        discoveryJob?.cancel()
        val generation = discoveryGeneration.value + 1
        discoveryGeneration.value = generation
        mutableDiscovery.value = CatalogUiState(provider, if (more) before.page else SourcePage(), loading = true, loaded = true)
        discoveryJob = effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext) {
            try {
                val language = effectiveLanguage(store.state.value.settings.language)
                suspend fun attempt() = diagnostics.trace(Component.NETWORK, DISCOVER, phase = provider) {
                    online { source(provider).browse(BrowseRequest(pageToken = if (more) before.page.nextPageToken else null,
                        language = if (language == LanguagePreference.ARABIC) "ar" else "en")) }
                }
                // Home loads suggestions on its own at launch, often before the network is up
                // (cold start, wake, captive portal). Retry a missing network briefly instead of
                // leaving an error that only a manual Retry clears. Other failures surface at once.
                var fetched: SourcePage? = null
                for (backoffMs in DISCOVERY_NETWORK_RETRIES_MS) {
                    try { fetched = attempt(); break }
                    catch (error: VeyraException) {
                        if (more || error.failure.code != FailureCode.NETWORK_UNAVAILABLE || generation != discoveryGeneration.value) throw error
                        delay(backoffMs)
                    }
                }
                val page = fetched ?: attempt()
                rememberPage(page)
                if (generation == discoveryGeneration.value) mutableDiscovery.update { it.copy(loading = false,
                    page = if (more) mergePages(before.page, page) else page) }
                cacheArtwork(page.items, page.shows)
            } catch (cancelled: CancellationException) {
                if (generation == discoveryGeneration.value) mutableDiscovery.update { it.copy(loading = false,
                    failure = if (store.state.value.settings.offlineOnly) AppFailure(FailureCode.OFFLINE_POLICY) else it.failure) }
                throw cancelled
            } catch (error: Exception) {
                if (generation == discoveryGeneration.value) mutableDiscovery.update { it.copy(loading = false, failure = failureOf(error)) }
            }
        }
    }

    private suspend fun loadCollection(collection: MediaCollection, more: Boolean) {
        val before = mutableCollections.value[collection.id] ?: CollectionUiState(collection)
        if (more && (before.loading || before.page.nextPageToken == null)) return
        collectionJobs.value[collection.id]?.cancel()
        mutableCollections.update { it + (collection.id to before.copy(loading = true, failure = null)) }
        val job = effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext, start = CoroutineStart.LAZY) {
            val thisJob = currentCoroutineContext()[Job]
            try {
                val page = diagnostics.trace(Component.NETWORK, COLLECTION, phase = collection.source.provider) {
                    online { source(collection.source.provider).browse(BrowseRequest(collection.kind,
                        collection.source.canonicalId, if (more) before.page.nextPageToken else null)) }
                }
                rememberPage(page)
                if (collectionJobs.value[collection.id] === thisJob) mutableCollections.update { it + (collection.id to before.copy(
                    loading = false, loaded = true, failure = null, page = if (more) mergePages(before.page, page)
                        .copy(items = before.page.items + page.items) else page)) }
                cacheArtwork(page.items, page.shows)
            } catch (cancelled: CancellationException) {
                if (collectionJobs.value[collection.id] === thisJob) mutableCollections.update { it + (collection.id to before.copy(loading = false,
                    failure = if (store.state.value.settings.offlineOnly) AppFailure(FailureCode.OFFLINE_POLICY) else before.failure)) }
                throw cancelled
            } catch (error: Exception) {
                if (collectionJobs.value[collection.id] === thisJob) mutableCollections.update { it + (collection.id to before.copy(loading = false, failure = failureOf(error))) }
            } finally {
                collectionJobs.update { if (it[collection.id] === thisJob) it - collection.id else it }
            }
        }
        collectionJobs.update { it + (collection.id to job) }
        job.start()
    }

    private suspend fun openShow(id: String) {
        navigate { it.open(AppDetail(DetailKind.SHOW, id)) }
        val show = store.state.value.shows[id] ?: return
        cacheArtwork(emptyList(), listOf(show))
        if (show.lastRefreshEpochMs == null && !store.state.value.settings.offlineOnly) refreshShow(id)
    }

    private suspend fun refreshShow(id: String) {
        if (id in mutablePodcastDetails.value.refreshing) return
        mutablePodcastDetails.update { it.copy(refreshing = it.refreshing + id, failures = it.failures - id) }
        effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext) {
            try { loadShow(id) }
            catch (cancelled: CancellationException) {
                if (store.state.value.settings.offlineOnly) mutablePodcastDetails.update { it.copy(failures = it.failures + (id to AppFailure(FailureCode.OFFLINE_POLICY))) }
                throw cancelled
            }
            catch (error: Exception) { mutablePodcastDetails.update { it.copy(failures = it.failures + (id to failureOf(error))) } }
            finally { mutablePodcastDetails.update { it.copy(refreshing = it.refreshing - id) } }
        }
    }

    private suspend fun loadShow(id: String) = diagnostics.trace(Component.NETWORK, SHOW) {
        val snapshot = store.state.value
        val show = snapshot.shows[id] ?: throw VeyraException(AppFailure(FailureCode.NOT_FOUND))
        val feed = online { podcastsSource.refreshFeed(show.feedUrl, show, snapshot.media.values.filter { it.showId == id }) }
        rememberPage(SourcePage(items = feed.episodes, shows = listOf(feed.show)))
        cacheArtwork(emptyList(), listOf(feed.show))
    }

    private suspend fun refreshFollowedShows() {
        if (refreshJob?.isActive == true) return
        mutablePodcasts.update { it.copy(isRefreshing = true, failure = null) }
        refreshJob = effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext) {
            try {
                for (id in store.state.value.followedShowIds) {
                    try { loadShow(id) }
                    catch (cancelled: CancellationException) { throw cancelled }
                    catch (error: Exception) { mutablePodcasts.update { it.copy(failure = failureOf(error)) } }
                }
            } catch (cancelled: CancellationException) {
                if (store.state.value.settings.offlineOnly) mutablePodcasts.update { it.copy(failure = AppFailure(FailureCode.OFFLINE_POLICY)) }
                throw cancelled
            } finally { mutablePodcasts.update { it.copy(isRefreshing = false) } }
        }
    }

    private suspend fun addFeed(url: String) {
        if (feedJob?.isActive == true) return
        mutablePodcasts.update { it.copy(addFeed = AddPodcastFeedUiState(url, isSubmitting = true)) }
        feedJob = effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext) {
            try {
                diagnostics.trace(Component.NETWORK, FEED) {
                    val feed = online { podcastsSource.refreshFeed(url) }
                    rememberPage(SourcePage(items = feed.episodes, shows = listOf(feed.show)))
                    store.update { it.copy(followedShowIds = it.followedShowIds + feed.show.id) }.getOrThrow()
                    mutablePodcasts.update { it.copy(addFeed = null) }
                    navigate { it.open(AppDetail(DetailKind.SHOW, feed.show.id)) }
                    cacheArtwork(emptyList(), listOf(feed.show))
                }
            } catch (cancelled: CancellationException) {
                mutablePodcasts.update { state ->
                    val feed = state.addFeed
                    if (feed != null && feed.url == url) state.copy(addFeed = feed.copy(isSubmitting = false,
                        failure = if (store.state.value.settings.offlineOnly) AppFailure(FailureCode.OFFLINE_POLICY) else feed.failure)) else state
                }
                throw cancelled
            } catch (error: Exception) {
                mutablePodcasts.update { it.copy(addFeed = AddPodcastFeedUiState(url, failure = failureOf(error))) }
            }
        }
    }

    private suspend fun rememberPage(page: SourcePage) {
        store.upsertCatalog(page.items, page.shows).getOrThrow()
    }

    private fun cacheArtwork(items: List<MediaItem>, shows: List<PodcastShow> = emptyList()) {
        if (store.state.value.settings.offlineOnly) return
        // Image metadata only. These jobs never acquire or play audio. A broken cover must not
        // replace a valid old image or turn successful catalog/audio work into a fatal error.
        (items.distinctBy { it.id }.map { suspend { artwork.cacheMedia(current(it)); Unit } } +
            shows.distinctBy { it.id }.map { show -> suspend { artwork.cacheShow(store.state.value.shows[show.id] ?: show); Unit } })
            .forEach { fetch -> effects.launch {
                try { diagnostics.trace(Component.NETWORK, ARTWORK) { artworkPermits.withPermit { online(fetch) } } }
                catch (cancelled: CancellationException) { throw cancelled }
                catch (_: Exception) { /* Honest monogram placeholder; no fake cover success. */ }
            } }
    }

    /** An active offline-policy change cancels the actual request coroutine, not just its spinner. */
    private suspend fun <T> online(block: suspend () -> T): T = diagnostics.trace(Component.NETWORK, ONLINE_ACCESS) {
        onlineAllowed(block)
    }

    private suspend fun <T> onlineAllowed(block: suspend () -> T): T = coroutineScope {
        if (closed) throw VeyraException(AppFailure(FailureCode.INVALID_STATE))
        if (store.state.value.settings.offlineOnly) throw VeyraException(AppFailure(FailureCode.OFFLINE_POLICY))
        val owner = currentCoroutineContext()[Job]!!
        val observer = launch(start = CoroutineStart.UNDISPATCHED) {
            combine(store.state.map { it.settings.offlineOnly }, closedState) { offline, closing -> offline || closing }
                .distinctUntilChanged().first { it }
            owner.cancel(CancellationException("media_execution_policy"))
        }
        try {
            currentCoroutineContext().ensureActive()
            block()
        } finally { observer.cancel() }
    }

    private suspend fun openExternal(url: String) = online {
        val safe = http.validateUrl(url)
        currentCoroutineContext().ensureActive()
        if (store.state.value.settings.offlineOnly) throw VeyraException(AppFailure(FailureCode.OFFLINE_POLICY))
        platform.openExternalUrl(safe)
    }

    private suspend fun openExternalInBackground(url: String) {
        effects.launch(currentCoroutineContext()[DiagnosticContext] ?: EmptyCoroutineContext) {
            try { diagnostics.trace(Component.NETWORK, OPEN_EXTERNAL) { withTimeout(30_000) { openExternal(url) } } }
            catch (cancelled: CancellationException) {
                currentCoroutineContext().ensureActive()
                fail(AppFailure(if (store.state.value.settings.offlineOnly) FailureCode.OFFLINE_POLICY else FailureCode.NETWORK_UNAVAILABLE))
            }
            catch (error: Exception) { report(error) }
        }
    }

    fun effectiveLanguage(value: LanguagePreference): LanguagePreference = when (value) {
        LanguagePreference.SYSTEM -> platform.systemLanguage.takeUnless { it == LanguagePreference.SYSTEM } ?: LanguagePreference.ENGLISH
        else -> value
    }

    private fun inform(text: TextKey) { mutableNotice.value = AppNotice(text = text) }
    private fun fail(failure: AppFailure) {
        diagnostics.record(Component.UI, NOTICE, DiagnosticOutcome.FAILED, failure = failure.code)
        val message = AppNotice(failure = failure)
        mutableFailureNotices.update { notices ->
            if (notices.lastOrNull()?.failure == failure) notices else (notices + message).takeLast(32)
        }
        mutableNotice.value = message
    }
    private fun report(error: Exception) = fail(failureOf(error))
    private fun failureOf(error: Throwable) = when (error) {
        is VeyraException -> error.failure
        is IllegalArgumentException -> AppFailure(FailureCode.INVALID_STATE)
        else -> AppFailure(FailureCode.UNEXPECTED)
    }

    suspend fun close(): Unit = withContext(NonCancellable) {
        lifecycleLock.withLock {
            if (!closed) {
                // Publish ownership before any fallible native release. A host may drop its
                // AppContainer reference after a failed close; retained callbacks/locks and
                // their dependencies must not then become eligible for collection.
                AppCleanupOwners.retain(this@AppContainer)
                closed = true
                actions.close()
                navigationWrites.close()
            }
            var failure = closeFailure
            suspend fun release(owner: Boolean = false, block: suspend () -> Unit) {
                try { block() } catch (error: Throwable) {
                    if (failure == null) failure = failureOf(error)
                    if (owner) dependentOwnerCloseFailed = true
                }
            }
            if (!closePreludeAttempted) {
                closePreludeAttempted = true
                // Stop admission/effects first. A download cleanup failure must not prevent
                // stopping audible playback and joining other already-admitted requests.
                release(owner = true) { effectsLifetime.cancelAndJoin() }
                release { downloads.close() }
                release(owner = true) { playback.close() }
                release(owner = true) { activeAcquisitions.value.forEach { it.await() } }
            } else if (!downloads.dependencyReleaseSafeAfterClose) {
                // Each explicit close may retry retained idempotent cleanup once. Never replay
                // a download, or infer consumption from job.join/zero native leases/empty maps.
                release { downloads.close() }
            }
            release { drainRejectedResources() }
            val rejectedDrained = rejectedResourceLock.withLock { rejectedResources.isEmpty() }
            if (!downloads.dependencyReleaseSafeAfterClose || !playback.dependencyReleaseSafeAfterClose || !rejectedDrained) {
                // Room, source clients, runtime and the parent lifetime are dependencies of
                // retained cleanup. Failed player/native drain also vetoes dependency release.
                if (failure == null) failure = AppFailure(FailureCode.BACKGROUND_RESTRICTED,
                    "download_owner_drain_failed_restart_required")
                closeFailure = failure
                throw VeyraException(checkNotNull(failure))
            }
            if (!dependentCloseAttempted) {
                dependentCloseAttempted = true
                release(owner = true) { artwork.close() }
                release(owner = true) { platform.closeMediaRuntime() }
                release(owner = true) { platform.youtube.close() }
                release(owner = true) { http.close() }
                if (mutableInitialization.value is AppInitialization.Ready) {
                    release { persistNavigationOrThrow() }
                    release { store.flush().getOrThrow() }
                    release { store.backup().getOrThrow() }
                }
                release(owner = true) { store.close() }
                release(owner = true) { lifetime.cancelAndJoin() }
            }
            closeFailure = failure
            // A known historical/checkpoint failure remains observable after successful drain,
            // but need not leak already-consumed owners. Unknown failed dependency closes remain
            // process-owned; their previous best-effort/no-repeat policy is not silently changed.
            if (!dependentOwnerCloseFailed) {
                AppCleanupOwners.release(this@AppContainer)
                dependencyReleaseAcknowledged.value = true
            }
            failure?.let { throw VeyraException(it) }
        }
    }
}

/** No I/O, jobs or retry loop. Only an explicit close can release a retained application graph. */
private object AppCleanupOwners {
    private val retained = MutableStateFlow<Set<AppContainer>>(emptySet())
    fun retain(owner: AppContainer) { retained.update { it + owner } }
    fun release(owner: AppContainer) { retained.update { it - owner } }
    fun contains(owner: AppContainer): Boolean = owner in retained.value
}

fun createAppContainer(platform: PlatformServices, parentScope: CoroutineScope): AppContainer = AppContainer(platform, parentScope)

private fun Set<String>.toggled(id: String): Set<String> = if (id in this) this - id else this + id
private fun mergeMedia(existing: Map<String, MediaItem>, items: List<MediaItem>): Map<String, MediaItem> = existing + items.associate { item ->
    item.id to item.copy(localArtworkPath = item.localArtworkPath ?: existing[item.id]?.localArtworkPath)
}
private fun mergePages(first: SourcePage, next: SourcePage) = SourcePage(
    items = (first.items + next.items).distinctBy { it.id },
    shows = (first.shows + next.shows).distinctBy { it.id },
    collections = (first.collections + next.collections).distinctBy { it.id },
    nextPageToken = next.nextPageToken,
    attribution = listOfNotNull(first.attribution, next.attribution).distinct().joinToString("\n").ifBlank { null },
    notice = next.notice ?: first.notice,
)
