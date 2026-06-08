const sagasContainer = document.getElementById('sagasContainer');
const streamContainer = document.getElementById('streamContainer');
const triggerBtn = document.getElementById('triggerBtn');

let lastEventCount = 0;
let lastTriggerCount = 0;

async function triggerFlow() {
    triggerBtn.disabled = true;
    triggerBtn.textContent = 'Triggering...';
    try {
        const response = await fetch('/trigger-flow', { method: 'POST' });
        const data = await response.json();
        console.log('Triggered Saga:', data.correlation_id);
    } catch (e) {
        console.error(e);
    } finally {
        setTimeout(() => {
            triggerBtn.disabled = false;
            triggerBtn.textContent = 'Trigger New Saga';
            fetchData();
        }, 500);
    }
}

triggerBtn.addEventListener('click', triggerFlow);

function processSagas(triggers, monitorEvents) {
    const sagas = {};

    // Initialize sagas from triggers
    triggers.forEach(t => {
        if (!sagas[t.aggregate_id]) {
            sagas[t.aggregate_id] = {
                id: t.aggregate_id,
                created_at: new Date(t.created_at),
                steps: {
                    f: 'pending',
                    y: 'pending',
                    z: 'pending',
                    a: 'pending'
                },
                status: 'Active'
            };
        }

        // If this is the trigger for 'a' (CH7), mark 'a' as started
        if (t.topic === 'CH7') {
            sagas[t.aggregate_id].steps.a = 'completed';
            sagas[t.aggregate_id].status = 'Completed';
        }
    });

    // Process monitor events
    monitorEvents.forEach(e => {
        if (sagas[e.correlation_id]) {
            const currentStep = sagas[e.correlation_id].steps[e.function_name];
            if (e.event_type === 'END') {
                sagas[e.correlation_id].steps[e.function_name] = 'completed';
            } else if (e.event_type === 'START' && currentStep !== 'completed') {
                sagas[e.correlation_id].steps[e.function_name] = 'started';
            }
        }
    });

    return Object.values(sagas).sort((a, b) => b.created_at - a.created_at);
}

function renderSagas(sagas) {
    sagasContainer.innerHTML = '';

    if (sagas.length === 0) {
        sagasContainer.innerHTML = '<div style="color: var(--text-muted); text-align: center; padding: 40px;">No active sagas. Click "Trigger New Saga" to start!</div>';
        return;
    }

    sagas.forEach(saga => {
        const isComplete = saga.status === 'Completed';
        const statusClass = isComplete ? 'status-completed' : 'status-active';

        const card = document.createElement('div');
        card.className = 'saga-card';
        card.innerHTML = `
            <div class="saga-header">
                <span class="saga-id">${saga.id.substring(0, 8)}...</span>
                <span class="saga-status ${statusClass}">${isComplete ? 'Saga Complete ✓' : 'In Progress ⏳'}</span>
            </div>
            <div class="saga-steps">
                ${['f', 'y', 'z', 'a'].map(fn => `
                    <div class="step ${saga.steps[fn]}">
                        <div class="step-indicator">${fn.toUpperCase()}</div>
                        <div class="step-label">${saga.steps[fn]}</div>
                    </div>
                `).join('')}
            </div>
        `;
        sagasContainer.appendChild(card);
    });
}

function renderStream(triggers, monitorEvents) {
    // Combine and sort all events chronologically descending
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

async function fetchData() {
    try {
        const res = await fetch('/api/dashboard-data');
        const data = await res.json();

        const sagas = processSagas(data.triggers, data.monitor_events);

        // Only re-render if we have new events (simple check to avoid CSS animation thrashing)
        if (data.triggers.length !== lastTriggerCount || data.monitor_events.length !== lastEventCount) {
            renderSagas(sagas);
            renderStream(data.triggers, data.monitor_events);
            lastTriggerCount = data.triggers.length;
            lastEventCount = data.monitor_events.length;
        }
    } catch (e) {
        console.error("Failed to fetch dashboard data", e);
    }
}

// Initial fetch and poll every 1 second
fetchData();
setInterval(fetchData, 1000);
