/**
 * Live Transcription Streaming Demo - Application Logic
 *
 * Task 7.4: Session Panel Component
 * Task 7.5: Instance Status Component
 * Task 7.6: Main Application Logic
 */

'use strict';

// Configuration
const CONFIG = {
    // Known instance ports
    instancePorts: [8081, 8082, 8083],
    // Instance status polling interval (ms)
    instancePollInterval: 5000,
    // Reconnection settings
    reconnectDelay: 2000,      // Initial delay before reconnect (ms)
    maxReconnectDelay: 30000,  // Maximum delay between reconnects (ms)
    reconnectBackoff: 1.5,     // Backoff multiplier for reconnect delay
    // API base URL (relative to current host)
    apiBasePath: '/api'
};

// Application state
const state = {
    sessions: new Map(),  // Map<sessionId, SessionState>
    instances: new Map()  // Map<port, InstanceState>
};

/**
 * Session state object
 * @typedef {Object} SessionState
 * @property {string} sessionId
 * @property {string} textSource
 * @property {string} fullText
 * @property {number} segmentCount
 * @property {number} lastSegmentIndex
 * @property {number} lastUpdated
 * @property {EventSource} eventSource
 * @property {HTMLElement} panel
 * @property {'connecting'|'connected'|'disconnected'|'error'} connectionStatus
 * @property {number} reconnectAttempts
 * @property {number|null} reconnectTimeoutId
 * @property {string|null} servingInstance - The instance (port) serving this session
 */

/**
 * Instance state object
 * @typedef {Object} InstanceState
 * @property {number} port
 * @property {string} host
 * @property {boolean} available - Whether the instance is responding
 * @property {number[]} partitions - Partition numbers assigned to this instance
 * @property {number} lastChecked - Timestamp of last status check
 */

// ============================================================================
// SESSION PANEL COMPONENT (Task 7.4)
// ============================================================================

/**
 * Creates a session panel element for displaying a transcription stream
 * @param {string} sessionId - The session identifier
 * @returns {HTMLElement} The session panel element
 */
function createSessionPanel(sessionId) {
    const panel = document.createElement('div');
    panel.className = 'session-panel';
    panel.dataset.sessionId = sessionId;

    panel.innerHTML = `
        <div class="panel-header">
            <span class="session-id">${escapeHtml(sessionId)}</span>
            <div class="panel-status">
                <span class="via-instance"></span>
                <span class="status-dot disconnected"></span>
                <span class="status-text">Connecting...</span>
            </div>
        </div>
        <div class="transcript-container">
            <p class="transcript-text"></p>
        </div>
        <div class="panel-footer">
            <span class="segment-count">Segments: 0</span>
            <button class="btn-close" title="Close session">&times;</button>
        </div>
    `;

    // Add close button handler
    const closeBtn = panel.querySelector('.btn-close');
    closeBtn.addEventListener('click', () => removeSession(sessionId));

    return panel;
}

/**
 * Updates the panel UI with new transcript state
 * @param {string} sessionId - The session identifier
 * @param {Object} data - The transcript state data
 */
function updatePanelWithData(sessionId, data) {
    const session = state.sessions.get(sessionId);
    if (!session || !session.panel) return;

    const panel = session.panel;

    // Update transcript text
    const transcriptText = panel.querySelector('.transcript-text');
    if (transcriptText && data.fullText !== undefined) {
        transcriptText.textContent = data.fullText;
        // Auto-scroll to bottom
        const container = panel.querySelector('.transcript-container');
        if (container) {
            container.scrollTop = container.scrollHeight;
        }
    }

    // Update segment count
    const segmentCount = panel.querySelector('.segment-count');
    if (segmentCount && data.segmentCount !== undefined) {
        segmentCount.textContent = `Segments: ${data.segmentCount}`;
    }

    // Update session state
    session.textSource = data.textSource || session.textSource;
    session.fullText = data.fullText || '';
    session.segmentCount = data.segmentCount || 0;
    session.lastSegmentIndex = data.lastSegmentIndex || -1;
    session.lastUpdated = data.lastUpdated || Date.now();
}

/**
 * Updates the connection status indicator in the panel
 * @param {string} sessionId - The session identifier
 * @param {'connecting'|'connected'|'disconnected'|'error'} status - Connection status
 * @param {string} [instancePort] - The instance port serving this session
 */
function updateConnectionStatus(sessionId, status, instancePort) {
    const session = state.sessions.get(sessionId);
    if (!session || !session.panel) return;

    const panel = session.panel;
    const statusDot = panel.querySelector('.status-dot');
    const statusText = panel.querySelector('.status-text');
    const viaInstance = panel.querySelector('.via-instance');

    session.connectionStatus = status;
    if (instancePort) {
        session.servingInstance = instancePort;
    }

    // Remove all status classes
    statusDot.classList.remove('connected', 'connecting', 'disconnected', 'error');

    // Update status indicator
    switch (status) {
        case 'connected':
            statusDot.classList.add('connected');
            statusText.textContent = 'Live';
            break;
        case 'connecting':
            statusDot.classList.add('connecting');
            statusText.textContent = 'Connecting...';
            break;
        case 'disconnected':
            statusDot.classList.add('disconnected');
            statusText.textContent = 'Reconnecting...';
            break;
        case 'error':
            statusDot.classList.add('error');
            statusText.textContent = 'Error';
            break;
    }

    // Update serving instance display
    if (viaInstance && session.servingInstance) {
        viaInstance.textContent = `via :${session.servingInstance}`;
    }
}

/**
 * Connects to the SSE endpoint for a session
 * @param {string} sessionId - The session identifier
 */
function connectToSession(sessionId) {
    const session = state.sessions.get(sessionId);
    if (!session) return;

    // Close existing connection if any
    if (session.eventSource) {
        session.eventSource.close();
        session.eventSource = null;
    }

    // Clear any pending reconnect
    if (session.reconnectTimeoutId) {
        clearTimeout(session.reconnectTimeoutId);
        session.reconnectTimeoutId = null;
    }

    updateConnectionStatus(sessionId, 'connecting');

    // Create SSE connection
    const sseUrl = `${CONFIG.apiBasePath}/sessions/${encodeURIComponent(sessionId)}/stream`;
    const eventSource = new EventSource(sseUrl);
    session.eventSource = eventSource;

    // Handle connection open
    eventSource.onopen = () => {
        console.log(`SSE connected for session: ${sessionId}`);
        session.reconnectAttempts = 0;  // Reset reconnect counter on successful connection
    };

    // Handle 'connected' event (initial state)
    eventSource.addEventListener('connected', (event) => {
        try {
            const data = JSON.parse(event.data);
            console.log(`Session ${sessionId} connected, initial state:`, data);

            // Extract instance port from current URL if not provided
            const instancePort = extractInstancePort();
            updateConnectionStatus(sessionId, 'connected', instancePort);
            updatePanelWithData(sessionId, data);
        } catch (err) {
            console.error(`Error parsing connected event for ${sessionId}:`, err);
        }
    });

    // Handle 'update' event (new segment)
    eventSource.addEventListener('update', (event) => {
        try {
            const data = JSON.parse(event.data);
            updatePanelWithData(sessionId, data);
        } catch (err) {
            console.error(`Error parsing update event for ${sessionId}:`, err);
        }
    });

    // Handle 'redirect' event (session is on another instance)
    eventSource.addEventListener('redirect', (event) => {
        try {
            const data = JSON.parse(event.data);
            console.log(`Session ${sessionId} redirect to:`, data);

            // Close this connection and reconnect to the correct instance
            eventSource.close();

            if (data.host && data.port) {
                session.servingInstance = data.port;
                // For now, we'll just try reconnecting - the proxy should handle it
                // In a multi-host setup, you might redirect to the other host
                scheduleReconnect(sessionId);
            }
        } catch (err) {
            console.error(`Error parsing redirect event for ${sessionId}:`, err);
        }
    });

    // Handle 'error' event from server
    eventSource.addEventListener('error', (event) => {
        // This handles both SSE 'error' events and connection errors
        if (eventSource.readyState === EventSource.CLOSED) {
            console.log(`SSE connection closed for session: ${sessionId}`);
            updateConnectionStatus(sessionId, 'disconnected');
            scheduleReconnect(sessionId);
        } else if (eventSource.readyState === EventSource.CONNECTING) {
            console.log(`SSE reconnecting for session: ${sessionId}`);
            updateConnectionStatus(sessionId, 'connecting');
        } else {
            console.error(`SSE error for session ${sessionId}:`, event);
            updateConnectionStatus(sessionId, 'error');
            scheduleReconnect(sessionId);
        }
    });
}

/**
 * Schedules a reconnection attempt with exponential backoff
 * @param {string} sessionId - The session identifier
 */
function scheduleReconnect(sessionId) {
    const session = state.sessions.get(sessionId);
    if (!session) return;

    // Clear any existing reconnect timeout
    if (session.reconnectTimeoutId) {
        clearTimeout(session.reconnectTimeoutId);
    }

    // Calculate delay with exponential backoff
    const delay = Math.min(
        CONFIG.reconnectDelay * Math.pow(CONFIG.reconnectBackoff, session.reconnectAttempts),
        CONFIG.maxReconnectDelay
    );

    console.log(`Scheduling reconnect for ${sessionId} in ${delay}ms (attempt ${session.reconnectAttempts + 1})`);

    session.reconnectTimeoutId = setTimeout(() => {
        session.reconnectAttempts++;
        connectToSession(sessionId);
    }, delay);
}

/**
 * Disconnects from a session's SSE endpoint
 * @param {string} sessionId - The session identifier
 */
function disconnectFromSession(sessionId) {
    const session = state.sessions.get(sessionId);
    if (!session) return;

    // Clear reconnect timeout
    if (session.reconnectTimeoutId) {
        clearTimeout(session.reconnectTimeoutId);
        session.reconnectTimeoutId = null;
    }

    // Close EventSource
    if (session.eventSource) {
        session.eventSource.close();
        session.eventSource = null;
    }

    updateConnectionStatus(sessionId, 'disconnected');
}

/**
 * Adds a new session panel and connects to its SSE stream
 * @param {string} sessionId - The session identifier
 */
function addSession(sessionId) {
    // Check if session already exists
    if (state.sessions.has(sessionId)) {
        console.log(`Session ${sessionId} already exists`);
        return;
    }

    // Create session state
    const sessionState = {
        sessionId: sessionId,
        textSource: '',
        fullText: '',
        segmentCount: 0,
        lastSegmentIndex: -1,
        lastUpdated: 0,
        eventSource: null,
        panel: null,
        connectionStatus: 'disconnected',
        reconnectAttempts: 0,
        reconnectTimeoutId: null,
        servingInstance: null
    };

    // Create panel element
    const panel = createSessionPanel(sessionId);
    sessionState.panel = panel;

    // Add to state
    state.sessions.set(sessionId, sessionState);

    // Add panel to DOM
    const panelContainer = document.getElementById('session-panels');
    if (panelContainer) {
        panelContainer.appendChild(panel);
    }

    // Hide empty state if visible
    updateEmptyState();

    // Connect to SSE stream
    connectToSession(sessionId);

    console.log(`Added session: ${sessionId}`);
}

/**
 * Removes a session panel and disconnects from its SSE stream
 * @param {string} sessionId - The session identifier
 */
function removeSession(sessionId) {
    const session = state.sessions.get(sessionId);
    if (!session) return;

    // Disconnect from SSE
    disconnectFromSession(sessionId);

    // Remove panel from DOM
    if (session.panel && session.panel.parentNode) {
        session.panel.parentNode.removeChild(session.panel);
    }

    // Remove from state
    state.sessions.delete(sessionId);

    // Show empty state if no sessions
    updateEmptyState();

    console.log(`Removed session: ${sessionId}`);
}

/**
 * Shows or hides the empty state based on session count
 */
function updateEmptyState() {
    const emptyState = document.getElementById('empty-state');
    const panelContainer = document.getElementById('session-panels');

    if (!emptyState) return;

    if (state.sessions.size === 0) {
        emptyState.classList.remove('hidden');
        if (panelContainer) {
            panelContainer.classList.add('hidden');
        }
    } else {
        emptyState.classList.add('hidden');
        if (panelContainer) {
            panelContainer.classList.remove('hidden');
        }
    }
}

// ============================================================================
// UTILITY FUNCTIONS
// ============================================================================

/**
 * Escapes HTML special characters to prevent XSS
 * @param {string} text - The text to escape
 * @returns {string} The escaped text
 */
function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

/**
 * Extracts the instance port from the current page URL
 * @returns {string|null} The port number or null
 */
function extractInstancePort() {
    const port = window.location.port;
    return port || null;
}

// ============================================================================
// INSTANCE STATUS COMPONENT (Task 7.5)
// ============================================================================

/**
 * Fetches instance status from a specific port
 * @param {number} port - The port number to check
 * @returns {Promise<InstanceState>} The instance state
 */
async function fetchInstanceStatus(port) {
    const instanceState = {
        port: port,
        host: window.location.hostname || 'localhost',
        available: false,
        partitions: [],
        lastChecked: Date.now()
    };

    try {
        // Build URL for the specific instance
        const protocol = window.location.protocol;
        const host = window.location.hostname || 'localhost';
        const url = `${protocol}//${host}:${port}/api/instances`;

        const response = await fetch(url, {
            method: 'GET',
            headers: { 'Accept': 'application/json' },
            // Short timeout for status checks
            signal: AbortSignal.timeout(3000)
        });

        if (response.ok) {
            const instances = await response.json();
            // Find this instance in the response
            const thisInstance = instances.find(i => i.port === port);
            if (thisInstance) {
                instanceState.available = true;
                instanceState.host = thisInstance.host || host;
                instanceState.partitions = Array.isArray(thisInstance.partitions)
                    ? thisInstance.partitions
                    : [];
            } else {
                // Instance responded but didn't list itself - still mark available
                instanceState.available = true;
            }
        }
    } catch (err) {
        // Instance not available (timeout, network error, etc.)
        console.debug(`Instance :${port} not available:`, err.message);
        instanceState.available = false;
    }

    return instanceState;
}

/**
 * Updates the instance status indicator in the UI
 * @param {InstanceState} instanceState - The instance state to display
 */
function updateInstanceStatusUI(instanceState) {
    const instanceEl = document.querySelector(`.instance[data-port="${instanceState.port}"]`);
    if (!instanceEl) return;

    const statusDot = instanceEl.querySelector('.status-dot');
    const portLabel = instanceEl.querySelector('.port');

    if (statusDot) {
        statusDot.classList.remove('connected', 'disconnected');
        statusDot.classList.add(instanceState.available ? 'connected' : 'disconnected');
        statusDot.title = instanceState.available
            ? `Connected - ${instanceState.partitions.length} partitions`
            : 'Disconnected';
    }

    if (portLabel) {
        // Show partition count if available
        if (instanceState.available && instanceState.partitions.length > 0) {
            portLabel.textContent = `:${instanceState.port} (${instanceState.partitions.length}p)`;
        } else {
            portLabel.textContent = `:${instanceState.port}`;
        }
    }

    // Update state
    state.instances.set(instanceState.port, instanceState);
}

/**
 * Polls all known instances and updates their status
 */
async function updateInstanceStatus() {
    // Fetch status from all known instance ports in parallel
    const statusPromises = CONFIG.instancePorts.map(port => fetchInstanceStatus(port));

    try {
        const results = await Promise.allSettled(statusPromises);

        results.forEach((result, index) => {
            if (result.status === 'fulfilled') {
                updateInstanceStatusUI(result.value);
            } else {
                // If the promise itself failed, mark instance as unavailable
                const port = CONFIG.instancePorts[index];
                updateInstanceStatusUI({
                    port: port,
                    host: window.location.hostname || 'localhost',
                    available: false,
                    partitions: [],
                    lastChecked: Date.now()
                });
            }
        });
    } catch (err) {
        console.error('Error updating instance status:', err);
    }
}

/**
 * Starts periodic polling of instance status
 * @returns {number} The interval ID for clearing later
 */
function startInstanceStatusPolling() {
    // Do an immediate check
    updateInstanceStatus();

    // Set up periodic polling
    return setInterval(updateInstanceStatus, CONFIG.instancePollInterval);
}

// ============================================================================
// MAIN APPLICATION LOGIC (Task 7.6)
// ============================================================================

/**
 * Fetches and displays active sessions from the API
 */
async function loadActiveSessions() {
    try {
        const response = await fetch(`${CONFIG.apiBasePath}/sessions`, {
            method: 'GET',
            headers: { 'Accept': 'application/json' },
            signal: AbortSignal.timeout(5000)
        });

        if (!response.ok) {
            if (response.status === 503) {
                console.log('Streams app not ready yet, will retry...');
                // Retry after a delay
                setTimeout(loadActiveSessions, 3000);
                return;
            }
            throw new Error(`Failed to fetch sessions: ${response.status}`);
        }

        const sessions = await response.json();
        console.log('Loaded active sessions:', sessions);

        // Add panels for each session
        if (Array.isArray(sessions)) {
            sessions.forEach(sessionId => {
                if (!state.sessions.has(sessionId)) {
                    addSession(sessionId);
                }
            });
        }
    } catch (err) {
        console.error('Error loading active sessions:', err);
        // Retry after a delay on network errors
        if (err.name === 'TimeoutError' || err.name === 'TypeError') {
            console.log('Will retry loading sessions...');
            setTimeout(loadActiveSessions, 3000);
        }
    }
}

/**
 * Handles reset button click - clears all sessions and state
 */
function handleReset() {
    if (!confirm('Reset will disconnect all sessions and clear the display. Continue?')) {
        return;
    }

    console.log('Resetting demo...');

    // Get all session IDs before clearing
    const sessionIds = Array.from(state.sessions.keys());

    // Remove all sessions
    sessionIds.forEach(sessionId => {
        removeSession(sessionId);
    });

    // Show empty state
    updateEmptyState();

    console.log('Demo reset complete');
}

/**
 * Shows the add session modal
 */
function showAddSessionModal() {
    const modal = document.getElementById('add-session-modal');
    if (modal) {
        modal.classList.remove('hidden');
        // Focus the select element
        const textSelect = document.getElementById('text-select');
        if (textSelect) {
            textSelect.focus();
        }
    }
}

/**
 * Hides the add session modal
 */
function hideAddSessionModal() {
    const modal = document.getElementById('add-session-modal');
    if (modal) {
        modal.classList.add('hidden');
    }
}

/**
 * Generates a unique session ID for a given text source
 * @param {string} textSource - The text source name (e.g., 'hamlet')
 * @returns {string} A unique session ID (e.g., 'hamlet-001')
 */
function generateSessionId(textSource) {
    // Find the highest existing sequence number for this text source
    let maxSequence = 0;
    const prefix = textSource + '-';

    state.sessions.forEach((session, sessionId) => {
        if (sessionId.startsWith(prefix)) {
            const suffix = sessionId.substring(prefix.length);
            const num = parseInt(suffix, 10);
            if (!isNaN(num) && num > maxSequence) {
                maxSequence = num;
            }
        }
    });

    // Generate new sequence number
    const newSequence = (maxSequence + 1).toString().padStart(3, '0');
    return `${textSource}-${newSequence}`;
}

/**
 * Handles add session modal start button
 */
function handleAddSessionStart() {
    const textSelect = document.getElementById('text-select');
    if (!textSelect) return;

    const textSource = textSelect.value;
    if (!textSource) {
        alert('Please select a text source');
        return;
    }

    // Generate a unique session ID
    const sessionId = generateSessionId(textSource);

    // Hide modal
    hideAddSessionModal();

    // Add the session panel and connect to its stream
    // Note: The producer must be running and producing events for this session
    // for the transcription to actually stream. This just creates the UI panel
    // and connects to the SSE endpoint.
    addSession(sessionId);

    console.log(`Started new session: ${sessionId}`);
}

/**
 * Handles add session button click - shows the modal
 */
function handleAddSession() {
    showAddSessionModal();
}

/**
 * Sets up event handlers for the add session modal
 */
function setupModalHandlers() {
    const modal = document.getElementById('add-session-modal');
    const backdrop = modal?.querySelector('.modal-backdrop');
    const cancelBtn = document.getElementById('modal-cancel');
    const startBtn = document.getElementById('modal-start');
    const textSelect = document.getElementById('text-select');

    // Close on backdrop click
    if (backdrop) {
        backdrop.addEventListener('click', hideAddSessionModal);
    }

    // Close on cancel button
    if (cancelBtn) {
        cancelBtn.addEventListener('click', hideAddSessionModal);
    }

    // Start session on start button
    if (startBtn) {
        startBtn.addEventListener('click', handleAddSessionStart);
    }

    // Allow Enter key to start session
    if (textSelect) {
        textSelect.addEventListener('keydown', (event) => {
            if (event.key === 'Enter') {
                handleAddSessionStart();
            }
        });
    }

    // Allow Escape key to close modal
    document.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') {
            const modal = document.getElementById('add-session-modal');
            if (modal && !modal.classList.contains('hidden')) {
                hideAddSessionModal();
            }
        }
    });
}

/**
 * Sets up event handlers for header buttons
 */
function setupButtonHandlers() {
    const resetBtn = document.getElementById('reset-btn');
    const addSessionBtn = document.getElementById('add-session-btn');

    if (resetBtn) {
        resetBtn.addEventListener('click', handleReset);
    }

    if (addSessionBtn) {
        addSessionBtn.addEventListener('click', handleAddSession);
    }
}

// ============================================================================
// INITIALIZATION
// ============================================================================

/**
 * Initialize application when DOM is ready
 */
document.addEventListener('DOMContentLoaded', () => {
    console.log('Transcription Streaming Demo initialized');

    // Initialize empty state
    updateEmptyState();

    // Task 7.5: Set up instance status polling
    startInstanceStatusPolling();

    // Task 7.6: Set up button handlers and load active sessions
    setupButtonHandlers();
    setupModalHandlers();
    loadActiveSessions();
});

// Export functions for testing and external use
if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
        createSessionPanel,
        updatePanelWithData,
        updateConnectionStatus,
        connectToSession,
        disconnectFromSession,
        addSession,
        removeSession,
        scheduleReconnect,
        escapeHtml,
        fetchInstanceStatus,
        updateInstanceStatusUI,
        updateInstanceStatus,
        startInstanceStatusPolling,
        loadActiveSessions,
        handleReset,
        handleAddSession,
        handleAddSessionStart,
        showAddSessionModal,
        hideAddSessionModal,
        generateSessionId,
        setupButtonHandlers,
        setupModalHandlers,
        state,
        CONFIG
    };
}
