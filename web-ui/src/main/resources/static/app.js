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
    reconnectDelay: 1000,      // Initial delay before reconnect (ms)
    maxReconnectDelay: 10000,  // Maximum delay between reconnects (ms)
    reconnectBackoff: 1.3,     // Backoff multiplier for reconnect delay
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

    // Update status indicator and via instance display
    switch (status) {
        case 'connected':
            statusDot.classList.add('connected');
            statusText.textContent = 'Live';
            if (viaInstance) {
                viaInstance.textContent = session.servingInstance ? `via :${session.servingInstance}` : '';
                viaInstance.style.opacity = '1';
            }
            break;
        case 'connecting':
            statusDot.classList.add('connecting');
            statusText.textContent = 'Connecting...';
            if (viaInstance) {
                viaInstance.style.opacity = '0.5';
            }
            break;
        case 'disconnected':
            statusDot.classList.add('disconnected');
            statusText.textContent = 'Reconnecting...';
            if (viaInstance) {
                viaInstance.style.opacity = '0.5';
            }
            break;
        case 'error':
            statusDot.classList.add('error');
            statusText.textContent = 'Error';
            if (viaInstance) {
                viaInstance.style.opacity = '0.5';
            }
            break;
    }
}

/**
 * Connects to the SSE endpoint for a session at a specific URL
 * @param {string} sessionId - The session identifier
 * @param {string} sseUrl - The full SSE URL to connect to
 */
function connectToSessionAtUrl(sessionId, sseUrl) {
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

    console.log(`Connecting to SSE: ${sseUrl}`);
    const eventSource = new EventSource(sseUrl);
    session.eventSource = eventSource;

    // Handle connection open
    eventSource.onopen = () => {
        console.log(`SSE connected for session: ${sessionId}`);
        session.reconnectAttempts = 0;
    };

    // Handle 'connected' event (initial state)
    eventSource.addEventListener('connected', (event) => {
        try {
            const data = JSON.parse(event.data);
            console.log(`Session ${sessionId} connected, initial state:`, data);
            // Extract port from URL - handle both absolute and relative URLs
            let instancePort = extractInstancePort();
            try {
                const url = new URL(sseUrl, window.location.origin);
                instancePort = url.port || instancePort;
            } catch (e) {
                // Fall back to current page's port
            }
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

    // Handle 'redirect' event - should not happen if already redirected
    eventSource.addEventListener('redirect', (event) => {
        try {
            const data = JSON.parse(event.data);
            console.log(`Session ${sessionId} double redirect to:`, data);
            eventSource.close();
            if (data.redirect) {
                connectToSessionAtUrl(sessionId, data.redirect);
            }
        } catch (err) {
            console.error(`Error parsing redirect event for ${sessionId}:`, err);
        }
    });

    // Handle errors
    eventSource.addEventListener('error', (event) => {
        // Always close the EventSource and use our own reconnect logic
        // This prevents the browser from auto-reconnecting to a dead server
        // Our reconnect goes through the base instance which will redirect correctly
        console.log(`SSE error for session ${sessionId}, readyState: ${eventSource.readyState}`);

        eventSource.close();
        session.eventSource = null;

        if (eventSource.readyState === EventSource.CLOSED || eventSource.readyState === EventSource.CONNECTING) {
            updateConnectionStatus(sessionId, 'disconnected');
        } else {
            updateConnectionStatus(sessionId, 'error');
        }

        // Always schedule our own reconnect through the base instance
        scheduleReconnect(sessionId);
    });

    // Handle close
    eventSource.onclose = () => {
        console.log(`SSE onclose for session: ${sessionId}`);
    };
}

/**
 * Connects to the SSE endpoint for a session (uses default instance)
 * @param {string} sessionId - The session identifier
 */
function connectToSession(sessionId) {
    const sseUrl = `${CONFIG.apiBasePath}/sessions/${encodeURIComponent(sessionId)}/stream`;
    connectToSessionAtUrl(sessionId, sseUrl);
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
            const data = await response.json();
            const instances = data.instances || [];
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
 * Fetches sessions from a specific instance
 * @param {number} port - The port number to query
 * @returns {Promise<string[]>} Array of session IDs
 */
async function fetchSessionsFromInstance(port) {
    try {
        const protocol = window.location.protocol;
        const host = window.location.hostname || 'localhost';
        const url = `${protocol}//${host}:${port}/api/sessions`;

        const response = await fetch(url, {
            method: 'GET',
            headers: { 'Accept': 'application/json' },
            signal: AbortSignal.timeout(3000)
        });

        if (response.ok) {
            const data = await response.json();
            return data.sessions || [];
        }
    } catch (err) {
        console.debug(`Could not fetch sessions from :${port}:`, err.message);
    }
    return [];
}

/**
 * Fetches and displays active sessions from all instances
 */
async function loadActiveSessions() {
    try {
        // Query all known instances in parallel
        const sessionPromises = CONFIG.instancePorts.map(port => fetchSessionsFromInstance(port));
        const results = await Promise.allSettled(sessionPromises);

        // Collect all unique session IDs
        const allSessions = new Set();
        results.forEach(result => {
            if (result.status === 'fulfilled' && Array.isArray(result.value)) {
                result.value.forEach(sessionId => allSessions.add(sessionId));
            }
        });

        console.log('Loaded active sessions from all instances:', Array.from(allSessions));

        // Add panels for each session
        allSessions.forEach(sessionId => {
            if (!state.sessions.has(sessionId)) {
                addSession(sessionId);
            }
        });

        // If no sessions found and no instances responded, retry
        if (allSessions.size === 0) {
            const anyResponded = results.some(r => r.status === 'fulfilled');
            if (!anyResponded) {
                console.log('No instances responded, will retry...');
                setTimeout(loadActiveSessions, 3000);
            }
        }
    } catch (err) {
        console.error('Error loading active sessions:', err);
        setTimeout(loadActiveSessions, 3000);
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
 * Fetches all available sessions from all instances
 * @returns {Promise<string[]>} Array of unique session IDs
 */
async function fetchAllAvailableSessions() {
    const allSessions = new Set();

    const sessionPromises = CONFIG.instancePorts.map(port => fetchSessionsFromInstance(port));
    const results = await Promise.allSettled(sessionPromises);

    results.forEach(result => {
        if (result.status === 'fulfilled' && Array.isArray(result.value)) {
            result.value.forEach(sessionId => allSessions.add(sessionId));
        }
    });

    return Array.from(allSessions).sort();
}

/**
 * Shows the add session modal and populates available sessions
 */
async function showAddSessionModal() {
    const modal = document.getElementById('add-session-modal');
    const sessionSelect = document.getElementById('session-select');
    const noSessionsHint = document.getElementById('no-sessions-hint');
    const startBtn = document.getElementById('modal-start');

    if (!modal || !sessionSelect) return;

    // Clear existing options and show loading
    sessionSelect.innerHTML = '<option value="">Loading...</option>';
    sessionSelect.disabled = true;
    if (startBtn) startBtn.disabled = true;
    if (noSessionsHint) noSessionsHint.style.display = 'none';

    // Show modal
    modal.classList.remove('hidden');

    // Fetch available sessions
    const allSessions = await fetchAllAvailableSessions();

    // Filter out sessions already being displayed
    const displayedSessions = new Set(state.sessions.keys());
    const availableSessions = allSessions.filter(id => !displayedSessions.has(id));

    // Populate dropdown
    sessionSelect.innerHTML = '';

    if (availableSessions.length === 0) {
        sessionSelect.innerHTML = '<option value="">No sessions available</option>';
        sessionSelect.disabled = true;
        if (startBtn) startBtn.disabled = true;
        if (noSessionsHint) noSessionsHint.style.display = 'block';
    } else {
        availableSessions.forEach(sessionId => {
            const option = document.createElement('option');
            option.value = sessionId;
            option.textContent = sessionId;
            sessionSelect.appendChild(option);
        });
        sessionSelect.disabled = false;
        if (startBtn) startBtn.disabled = false;
        if (noSessionsHint) noSessionsHint.style.display = 'none';
        sessionSelect.focus();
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
 * Handles watch session modal button click
 */
function handleAddSessionStart() {
    const sessionSelect = document.getElementById('session-select');
    if (!sessionSelect) return;

    const sessionId = sessionSelect.value;
    if (!sessionId) {
        alert('Please select a session');
        return;
    }

    // Hide modal
    hideAddSessionModal();

    // Add the session panel and connect to its stream
    addSession(sessionId);

    console.log(`Watching session: ${sessionId}`);
}

/**
 * Handles add session button click - shows the modal
 */
function handleAddSession() {
    showAddSessionModal();
}

/**
 * Sets up event handlers for the watch session modal
 */
function setupModalHandlers() {
    const modal = document.getElementById('add-session-modal');
    const backdrop = modal?.querySelector('.modal-backdrop');
    const cancelBtn = document.getElementById('modal-cancel');
    const startBtn = document.getElementById('modal-start');
    const sessionSelect = document.getElementById('session-select');

    // Close on backdrop click
    if (backdrop) {
        backdrop.addEventListener('click', hideAddSessionModal);
    }

    // Close on cancel button
    if (cancelBtn) {
        cancelBtn.addEventListener('click', hideAddSessionModal);
    }

    // Watch session on button click
    if (startBtn) {
        startBtn.addEventListener('click', handleAddSessionStart);
    }

    // Allow Enter key to watch session
    if (sessionSelect) {
        sessionSelect.addEventListener('keydown', (event) => {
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
