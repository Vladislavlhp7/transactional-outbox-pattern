const streamContainer = document.getElementById('streamContainer');
const triggerBtn = document.getElementById('triggerBtn');
const currentSagaIdSpan = document.getElementById('currentSagaId');
const dlqContainer = document.getElementById('dlqContainer');

let currentSagaId = null;
let lastEventCount = 0;
let lastTriggerCount = 0;

function switchTab(tab) {
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.getElementById(`tab-${tab}`).classList.add('active');

    document.getElementById('graphSection').style.display = tab === 'graph' ? 'block' : 'none';
    document.getElementById('dlqSection').style.display = tab === 'dlq' ? 'block' : 'none';

    if (tab === 'dlq') {
        fetchDlqData();
    }
}

async function triggerFlow() {
    triggerBtn.disabled = true;
    triggerBtn.textContent = 'Creating...';
    try {
        const response = await fetch('/api/sagas', { method: 'POST' });
        const data = await response.json();
        currentSagaId = data.correlation_id;
        currentSagaIdSpan.textContent = currentSagaId;
        resetGraph();
    } catch (e) {
        console.error(e);
    } finally {
        setTimeout(() => {
            triggerBtn.disabled = false;
            triggerBtn.textContent = 'Restart Exercise (New Saga)';
            fetchData();
        }, 500);
    }
}

async function triggerAirflowFlow() {
    const airflowBtn = document.getElementById('airflowTriggerBtn');
    if (!airflowBtn) return;
    airflowBtn.disabled = true;
    airflowBtn.textContent = 'Creating...';
    try {
        const response = await fetch('/api/sagas/airflow', { method: 'POST' });
        const data = await response.json();
        currentSagaId = data.correlation_id;
        currentSagaIdSpan.textContent = currentSagaId;
        resetGraph();
    } catch (e) {
        console.error(e);
    } finally {
        setTimeout(() => {
            airflowBtn.disabled = false;
            airflowBtn.textContent = 'Create & Run Airflow Saga';
            fetchData();
        }, 500);
    }
}

async function triggerFunction(functionName, btn) {
    if (!currentSagaId) return;
    btn.disabled = true;
    btn.textContent = 'Triggering...';
    try {
        await fetch(`/api/sagas/${currentSagaId}/trigger/${functionName}`, { method: 'POST' });
    } catch (e) {
        console.error(e);
    } finally {
        fetchData();
    }
}

triggerBtn.addEventListener('click', triggerFlow);
const airflowTriggerBtn = document.getElementById('airflowTriggerBtn');
if (airflowTriggerBtn) {
    airflowTriggerBtn.addEventListener('click', triggerAirflowFlow);
}

// Draggable canvas functionality
function makeDraggable(el, container) {
    let pos1 = 0, pos2 = 0, pos3 = 0, pos4 = 0;

    el.addEventListener('mousedown', dragMouseDown);
    el.addEventListener('touchstart', dragMouseDown, { passive: false });

    function dragMouseDown(e) {
        // If clicking on button or interactive elements, don't drag
        if (e.target.closest('.node-btn') || e.target.closest('button')) {
            return;
        }

        e = e || window.event;
        const clientX = e.touches ? e.touches[0].clientX : e.clientX;
        const clientY = e.touches ? e.touches[0].clientY : e.clientY;

        pos3 = clientX;
        pos4 = clientY;

        document.addEventListener('mouseup', closeDragElement);
        document.addEventListener('touchend', closeDragElement);
        document.addEventListener('mousemove', elementDrag);
        document.addEventListener('touchmove', elementDrag, { passive: false });

        el.style.zIndex = 100; // Bring to front while dragging
    }

    function elementDrag(e) {
        e = e || window.event;
        const clientX = e.touches ? e.touches[0].clientX : e.clientX;
        const clientY = e.touches ? e.touches[0].clientY : e.clientY;

        pos1 = pos3 - clientX;
        pos2 = pos4 - clientY;
        pos3 = clientX;
        pos4 = clientY;

        let newLeft = el.offsetLeft - pos1;
        let newTop = el.offsetTop - pos2;

        // Bounding box constraints
        const maxLeft = container.clientWidth - el.offsetWidth;
        const maxTop = container.clientHeight - el.offsetHeight;

        if (newLeft < 0) newLeft = 0;
        if (newLeft > maxLeft) newLeft = maxLeft;
        if (newTop < 0) newTop = 0;
        if (newTop > maxTop) newTop = maxTop;

        el.style.left = newLeft + "px";
        el.style.top = newTop + "px";

        updateLines();
    }

    function closeDragElement() {
        document.removeEventListener('mouseup', closeDragElement);
        document.removeEventListener('touchend', closeDragElement);
        document.removeEventListener('mousemove', elementDrag);
        document.removeEventListener('touchmove', elementDrag);

        el.style.zIndex = 5; // Reset z-index
    }
}

// Calculate center points and redraw Bezier curves
function updateLines() {
    const container = document.getElementById('sagaGraph');
    if (!container) return;

    const f = document.getElementById('node-f');
    const y = document.getElementById('node-y');
    const z = document.getElementById('node-z');
    const agg = document.getElementById('node-agg');
    const a = document.getElementById('node-a');

    if (!f || !y || !z || !agg || !a) return;

    function getOutputPort(el) {
        return {
            x: el.offsetLeft + el.offsetWidth,
            y: el.offsetTop + el.offsetHeight / 2
        };
    }

    function getInputPort(el) {
        return {
            x: el.offsetLeft,
            y: el.offsetTop + el.offsetHeight / 2
        };
    }

    const portF = getOutputPort(f);
    const portY = getOutputPort(y);
    const portZ = getOutputPort(z);

    const portAggIn = getInputPort(agg);
    const portAggOut = getOutputPort(agg);

    const portA = getInputPort(a);

    setBezierPath('line-f', portF, portAggIn);
    setBezierPath('line-y', portY, portAggIn);
    setBezierPath('line-z', portZ, portAggIn);
    setBezierPath('line-a', portAggOut, portA);
}

function setBezierPath(pathId, start, end) {
    const path = document.getElementById(pathId);
    if (!path) return;

    const x1 = start.x;
    const y1 = start.y;
    const x2 = end.x;
    const y2 = end.y;

    const dx = Math.max(Math.abs(x2 - x1) * 0.5, 30);
    const d = `M ${x1},${y1} C ${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`;
    path.setAttribute('d', d);
}

// Update state on a single node card
function setNodeState(nodeId, state) {
    const el = document.getElementById(`node-${nodeId}`);
    if (!el) return;

    el.className = `graph-node ${state}`;

    const statusLabel = el.querySelector('.node-status-label');
    if (statusLabel) {
        statusLabel.textContent = (nodeId === 'agg' && state === 'pending') ? 'waiting' : state;
    }

    const btn = el.querySelector('.node-btn');
    if (btn) {
        if (state === 'pending') {
            btn.disabled = (nodeId === 'a'); // Disabled initially for A
            btn.textContent = 'Trigger';
        } else if (state === 'triggered') {
            btn.disabled = true;
            btn.textContent = 'Triggering...';
        } else if (state === 'started') {
            btn.disabled = true;
            btn.textContent = 'Running...';
        } else if (state === 'completed') {
            btn.disabled = false;
            btn.textContent = 'Retrigger';
        } else if (state === 'failed') {
            btn.disabled = false;
            btn.textContent = 'Retry';
        }

        // Special dynamic dependency check for A's Trigger button
        if (nodeId === 'a' && state === 'pending') {
            const aggEl = document.getElementById('node-agg');
            const isAggCompleted = aggEl && aggEl.classList.contains('completed');
            if (!isAggCompleted) {
                btn.disabled = true;
                btn.textContent = 'Trigger';
            } else {
                btn.disabled = false;
                btn.textContent = 'Trigger';
            }
        }
    }
}

function resetGraph() {
    ['f', 'y', 'z', 'agg', 'a'].forEach(node => {
        setNodeState(node, 'pending');
    });
    document.querySelectorAll('.graph-lines path').forEach(path => {
        path.classList.remove('active');
    });
    updateLines();
}

function updateGraphState(sagas) {
    if (!currentSagaId || !sagas[currentSagaId]) return;

    const saga = sagas[currentSagaId];

    // 1. Update F, Y, Z states and their lines
    ['f', 'y', 'z'].forEach(fn => {
        const state = saga.steps[fn];
        setNodeState(fn, state);

        const line = document.getElementById(`line-${fn}`);
        if (state === 'completed' && line) {
            line.classList.add('active');
        } else if (line) {
            line.classList.remove('active');
        }
    });

    // 2. Update Aggregator state
    let aggState = 'pending';
    let aggLabel = 'waiting';
    const isFyzDone = saga.steps.f === 'completed' && saga.steps.y === 'completed' && saga.steps.z === 'completed';
    const isFyzStarted = saga.steps.f !== 'pending' || saga.steps.y !== 'pending' || saga.steps.z !== 'pending';

    if (isFyzDone) {
        aggState = 'completed';
        aggLabel = 'ready';
        document.getElementById('line-a').classList.add('active');
    } else if (isFyzStarted) {
        aggState = 'started';
        aggLabel = 'aggregating';
        document.getElementById('line-a').classList.remove('active');
    } else {
        aggState = 'pending';
        aggLabel = 'waiting';
        document.getElementById('line-a').classList.remove('active');
    }

    const aggEl = document.getElementById('node-agg');
    if (aggEl) {
        aggEl.className = `graph-node ${aggState}`;
        const statusLabel = aggEl.querySelector('.node-status-label');
        if (statusLabel) statusLabel.textContent = aggLabel;
    }

    // 3. Update A state
    const aState = saga.steps.a;
    setNodeState('a', aState);

    // 4. Make sure lines are correctly aligned with current node positions
    updateLines();
}

function processSagas(triggers, monitorEvents) {
    const sagas = {};

    triggers.forEach(t => {
        if (!sagas[t.aggregate_id]) {
            sagas[t.aggregate_id] = {
                id: t.aggregate_id,
                steps: { f: 'pending', y: 'pending', z: 'pending', a: 'pending' }
            };
        }

        if (t.topic === 'CH7') {
            if (sagas[t.aggregate_id].steps.a === 'pending') {
                sagas[t.aggregate_id].steps.a = 'triggered';
            }
        } else if (t.topic === 'CH1' && sagas[t.aggregate_id].steps.f === 'pending') {
            sagas[t.aggregate_id].steps.f = 'triggered';
        } else if (t.topic === 'CH3' && sagas[t.aggregate_id].steps.y === 'pending') {
            sagas[t.aggregate_id].steps.y = 'triggered';
        } else if (t.topic === 'CH5' && sagas[t.aggregate_id].steps.z === 'pending') {
            sagas[t.aggregate_id].steps.z = 'triggered';
        }
    });

    monitorEvents.forEach(e => {
        if (sagas[e.correlation_id]) {
            const currentStep = sagas[e.correlation_id].steps[e.function_name];
            if (e.event_type === 'END') {
                sagas[e.correlation_id].steps[e.function_name] = 'completed';
            } else if (e.event_type === 'START' && currentStep !== 'completed') {
                sagas[e.correlation_id].steps[e.function_name] = 'started';
            } else if (e.event_type === 'FAIL') {
                sagas[e.correlation_id].steps[e.function_name] = 'failed';
            }
        }
    });

    return sagas;
}

function renderStream(triggers, monitorEvents) {
    const allEvents = [
        ...triggers.map(t => ({
            type: 'TRIGGER',
            time: new Date(t.created_at),
            desc: `Outbox Trigger added for topic <span class="highlight">${t.topic}</span>`
        })),
        ...monitorEvents.map(e => ({
            type: e.event_type,
            time: new Date(e.created_at),
            desc: `Function <span class="highlight">${e.function_name}</span> reported ${e.event_type}`
        }))
    ].sort((a, b) => b.time - a.time);

    streamContainer.innerHTML = '';
    allEvents.slice(0, 50).forEach(ev => {
        const item = document.createElement('div');
        item.className = `event-item type-${ev.type}`;
        item.innerHTML = `
            <div class="event-time">${ev.time.toLocaleTimeString()}</div>
            <div class="event-desc">${ev.desc}</div>
        `;
        streamContainer.appendChild(item);
    });
}

async function fetchDlqData() {
    try {
        const res = await fetch('/api/dlq');
        const dlqItems = await res.json();

        dlqContainer.innerHTML = '';
        if (dlqItems.length === 0) {
            dlqContainer.innerHTML = '<tr><td colspan="4" style="text-align: center; color: var(--text-muted);">No messages in Dead Letter Queue</td></tr>';
            return;
        }

        dlqItems.forEach(item => {
            const tr = document.createElement('tr');
            tr.innerHTML = `
                <td>${item.topic}</td>
                <td style="color: #ff1744;">${item.error_reason}</td>
                <td><div class="raw-payload">${item.raw_payload}</div></td>
                <td>${new Date(item.created_at).toLocaleString()}</td>
            `;
            dlqContainer.appendChild(tr);
        });
    } catch (e) {
        console.error("Failed to fetch DLQ data", e);
    }
}

async function fetchData() {
    try {
        const url = currentSagaId ? `/api/dashboard-data?correlation_id=${currentSagaId}` : '/api/dashboard-data';
        const res = await fetch(url);
        const data = await res.json();

        const sagas = processSagas(data.triggers, data.monitor_events);

        if (data.triggers.length !== lastTriggerCount || data.monitor_events.length !== lastEventCount) {
            updateGraphState(sagas);
            renderStream(data.triggers, data.monitor_events);
            lastTriggerCount = data.triggers.length;
            lastEventCount = data.monitor_events.length;
        }
    } catch (e) {
        console.error("Failed to fetch dashboard data", e);
    }
}

// Initialize dragging on elements
const sagaGraph = document.getElementById('sagaGraph');
['node-f', 'node-y', 'node-z', 'node-agg', 'node-a'].forEach(id => {
    const el = document.getElementById(id);
    if (el) {
        makeDraggable(el, sagaGraph);
    }
});

// Window resize listener
window.addEventListener('resize', updateLines);

// Initial state
if (!currentSagaId) {
    triggerFlow();
} else {
    updateLines();
}

setInterval(fetchData, 1000);
