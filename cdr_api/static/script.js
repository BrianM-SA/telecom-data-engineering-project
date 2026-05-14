// Set default date range to last 7 days
function setDefaultDates() {
    const endTime = new Date();
    const startTime = new Date(endTime.getTime() - 7 * 24 * 60 * 60 * 1000);
    document.getElementById('end-time').value = formatDateForInput(endTime);
    document.getElementById('start-time').value = formatDateForInput(startTime);
}

function formatDateForInput(date) {
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, '0');
    const day = String(date.getDate()).padStart(2, '0');
    const hours = String(date.getHours()).padStart(2, '0');
    const minutes = String(date.getMinutes()).padStart(2, '0');
    return `${year}-${month}-${day}T${hours}:${minutes}`;
}

// unchanged
function formatDateForAPI(dateString) {
    const date = new Date(dateString);
    return date.toISOString().split('.')[0];
}

// unchanged
function formatDuration(seconds) {
    if (!seconds) return '0s';
    const hours = Math.floor(seconds / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    const secs = seconds % 60;
    if (hours > 0) return `${hours}h ${minutes}m`;
    if (minutes > 0) return `${minutes}m ${secs}s`;
    return `${secs}s`;
}

// unchanged
function formatDataVolume(bytes) {
    if (!bytes) return '0 MB';
    const mb = bytes / (1024 * 1024);
    if (mb > 1024) return `${(mb / 1024).toFixed(2)} GB`;
    return `${mb.toFixed(2)} MB`;
}

// unchanged
function showStatus(message, type = 'loading') {
    const status = document.getElementById('status');
    status.textContent = message;
    status.className = `status ${type}`;
}

// unchanged
function clearStatus() {
    const status = document.getElementById('status');
    status.textContent = '';
    status.className = 'status';
}

// unchanged
async function searchUsageData() {
    const msisdn = document.getElementById('msisdn').value.trim();
    const startTime = document.getElementById('start-time').value;
    const endTime = document.getElementById('end-time').value;

    if (!msisdn || !startTime || !endTime) {
        showStatus('Please fill in all required fields', 'error');
        return;
    }
    if (startTime >= endTime) {
        showStatus('Start time must be before end time', 'error');
        return;
    }

    const searchBtn = document.getElementById('search-btn');
    const originalText = searchBtn.textContent;
    searchBtn.disabled = true;
    searchBtn.textContent = 'Searching...';
    showStatus('Loading CDR data...', 'loading');

    try {
        const startISO = formatDateForAPI(startTime);
        const endISO   = formatDateForAPI(endTime);

        const response = await fetch(
            `/api/data_usage?msisdn=${encodeURIComponent(msisdn)}&start_time=${encodeURIComponent(startISO)}&end_time=${encodeURIComponent(endISO)}`
        );

        if (!response.ok) {
            const error = await response.json();
            showStatus(`Error: ${error.error || 'Failed to fetch data'}`, 'error');
            return;
        }

        const data = await response.json();
        displayResults(data);

        // CHANGED: use summary fields that actually exist in the response
        const total = data.summary.data_records + data.summary.voice_records;
        showStatus(`✓ Successfully loaded ${total} records`, 'success');

        window.lastQueryData = data;
    } catch (error) {
        console.error('Error:', error);
        showStatus(`Error: ${error.message}`, 'error');
    } finally {
        searchBtn.disabled = false;
        searchBtn.textContent = originalText;
    }
}

function displayResults(data) {
    // ── CHANGED: compute summary values from aggregated HVS response ──────────

    // Total voice calls = sum of record_count across all voice_usage rows
    const totalVoiceCalls = data.voice_usage.reduce((s, r) => s + r.record_count, 0);

    // Total call duration = sum of total_duration_sec
    const totalDurationSec = data.voice_usage.reduce((s, r) => s + r.total_duration_sec, 0);

    // Total data bytes = sum of total_bytes across all data_usage rows
    const totalDataBytes = data.data_usage.reduce((s, r) => s + r.total_bytes, 0);

    // Summary cards
    document.getElementById('total-calls').textContent    = totalVoiceCalls;
    document.getElementById('total-duration').textContent = formatDuration(totalDurationSec);
    document.getElementById('total-data').textContent     = formatDataVolume(totalDataBytes);
    document.getElementById('data-events').textContent    = data.summary.data_records;
    // CHANGED: unique_towers not available in HVS layer — show N/A
    document.getElementById('unique-towers').textContent  = 'N/A';

    // ── CHANGED: call type distribution from voice_usage aggregates ───────────
    const callTypeSummary = document.getElementById('call-types-summary');
    let callTypesHtml = '<ul style="list-style:none;">';
    for (const r of data.voice_usage) {
        const pct = totalVoiceCalls > 0
            ? ((r.record_count / totalVoiceCalls) * 100).toFixed(1)
            : 0;
        callTypesHtml += `<li style="margin-bottom:8px;">
            <strong>${r.call_type}:</strong> ${r.record_count} calls (${pct}%)
            &nbsp;|&nbsp; ${formatDuration(r.total_duration_sec)}
            &nbsp;|&nbsp; ZAR ${r.cost_zar.toFixed(4)}
        </li>`;
    }
    callTypesHtml += '</ul>';
    callTypeSummary.innerHTML = callTypesHtml;

    // ── CHANGED: voice table shows aggregated daily summaries ─────────────────
    const voiceBody = document.getElementById('voice-records-body');
    voiceBody.innerHTML = '';

    // Update table headers to match aggregated data
    document.querySelector('#voice-records-table thead tr').innerHTML = `
        <th>Date</th>
        <th>Call Type</th>
        <th>Total Duration</th>
        <th>Records</th>
        <th>Cost (ZAR)</th>
    `;

    data.voice_usage.forEach(r => {
        const row = document.createElement('tr');
        row.innerHTML = `
            <td>${r.summary_date}</td>
            <td>${r.call_type}</td>
            <td>${formatDuration(r.total_duration_sec)}</td>
            <td>${r.record_count}</td>
            <td>${r.cost_zar.toFixed(4)}</td>
        `;
        voiceBody.appendChild(row);
    });

    document.getElementById('voice-records-info').textContent =
        `Showing ${data.voice_usage.length} aggregated voice records`;

    // ── CHANGED: data table shows aggregated daily summaries ──────────────────
    const dataBody = document.getElementById('data-records-body');
    dataBody.innerHTML = '';

    // Update table headers to match aggregated data
    document.querySelector('#data-records-table thead tr').innerHTML = `
        <th>Date</th>
        <th>Usage Type</th>
        <th>Total (MB)</th>
        <th>Records</th>
        <th>Cost (ZAR)</th>
    `;

    data.data_usage.forEach(r => {
        const row = document.createElement('tr');
        row.innerHTML = `
            <td>${r.summary_date}</td>
            <td>${r.usage_type}</td>
            <td>${formatDataVolume(r.total_bytes)}</td>
            <td>${r.record_count}</td>
            <td>${r.cost_zar.toFixed(4)}</td>
        `;
        dataBody.appendChild(row);
    });

    document.getElementById('data-records-info').textContent =
        `Showing ${data.data_usage.length} aggregated data records`;

    document.getElementById('results-section').style.display = 'block';
    window.scrollTo({ top: 0, behavior: 'smooth' });
}

// unchanged
function exportAsJSON() {
    if (!window.lastQueryData) {
        showStatus('No data to export', 'error');
        return;
    }
    const data = window.lastQueryData;
    const jsonString = JSON.stringify(data, null, 2);
    const blob = new Blob([jsonString], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `cdr_usage_${data.msisdn}_${new Date().toISOString().split('T')[0]}.json`;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
    showStatus('✓ Data exported successfully', 'success');
}

// unchanged
document.addEventListener('DOMContentLoaded', function() {
    setDefaultDates();
    document.getElementById('search-btn').addEventListener('click', searchUsageData);
    document.getElementById('export-btn').addEventListener('click', exportAsJSON);
    document.getElementById('msisdn').addEventListener('keypress', function(e) {
        if (e.key === 'Enter') searchUsageData();
    });
});
