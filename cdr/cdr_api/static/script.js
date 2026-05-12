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

function formatDateForAPI(dateString) {
    // Convert from datetime-local format to ISO format
    const date = new Date(dateString);
    return date.toISOString().split('.')[0];
}

function formatDuration(seconds) {
    if (!seconds) return '0s';
    const hours = Math.floor(seconds / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    const secs = seconds % 60;
    
    if (hours > 0) {
        return `${hours}h ${minutes}m`;
    } else if (minutes > 0) {
        return `${minutes}m ${secs}s`;
    } else {
        return `${secs}s`;
    }
}

function formatDataVolume(bytes) {
    if (!bytes) return '0 MB';
    const mb = bytes / (1024 * 1024);
    if (mb > 1024) {
        return `${(mb / 1024).toFixed(2)} GB`;
    }
    return `${mb.toFixed(2)} MB`;
}

function showStatus(message, type = 'loading') {
    const status = document.getElementById('status');
    status.textContent = message;
    status.className = `status ${type}`;
}

function clearStatus() {
    const status = document.getElementById('status');
    status.textContent = '';
    status.className = 'status';
}

async function searchUsageData() {
    const msisdn = document.getElementById('msisdn').value.trim();
    const startTime = document.getElementById('start-time').value;
    const endTime = document.getElementById('end-time').value;

    // Validation
    if (!msisdn || !startTime || !endTime) {
        showStatus('Please fill in all required fields', 'error');
        return;
    }

    if (startTime >= endTime) {
        showStatus('Start time must be before end time', 'error');
        return;
    }

    // Disable search button
    const searchBtn = document.getElementById('search-btn');
    const originalText = searchBtn.textContent;
    searchBtn.disabled = true;
    searchBtn.textContent = 'Searching...';

    showStatus('Loading CDR data...', 'loading');

    try {
        // Convert dates to ISO format
        const startISO = formatDateForAPI(startTime);
        const endISO = formatDateForAPI(endTime);

        // Call API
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
        showStatus(`✓ Successfully loaded ${data.voice_records_count + data.data_records_count} records`, 'success');

        // Store data for export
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
    // Display summary cards
    document.getElementById('total-calls').textContent = data.summary.total_voice_calls;
    document.getElementById('total-duration').textContent = formatDuration(data.summary.total_call_duration_seconds);
    document.getElementById('total-data').textContent = formatDataVolume(data.summary.total_data_bytes);
    document.getElementById('data-events').textContent = data.data_records_count;
    document.getElementById('unique-towers').textContent = data.summary.unique_towers.length;

    // Display call type distribution
    const callTypeSummary = document.getElementById('call-types-summary');
    let callTypesHtml = '<ul style="list-style: none;">';
    for (const [type, count] of Object.entries(data.summary.call_types)) {
        const percentage = ((count / data.summary.total_voice_calls) * 100).toFixed(1);
        callTypesHtml += `<li style="margin-bottom: 8px;"><strong>${type}:</strong> ${count} calls (${percentage}%)</li>`;
    }
    callTypesHtml += '</ul>';
    callTypeSummary.innerHTML = callTypesHtml;

    // Display voice records table
    const voiceRecordsBody = document.getElementById('voice-records-body');
    voiceRecordsBody.innerHTML = '';

    const maxRecordsToDisplay = 50;
    const voiceRecordsToDisplay = data.voice_records.slice(0, maxRecordsToDisplay);

    voiceRecordsToDisplay.forEach(record => {
        const row = document.createElement('tr');
        const startTime = new Date(record.start_time).toLocaleString();
        
        row.innerHTML = `
            <td>${startTime}</td>
            <td>${record.duration_seconds || '-'}</td>
            <td>${record.call_type || '-'}</td>
            <td>${record.tower_id || '-'}</td>
            <td>${record.destination_number || '-'}</td>
        `;
        voiceRecordsBody.appendChild(row);
    });

    // Display voice records info
    const voiceRecordsInfo = document.getElementById('voice-records-info');
    if (data.voice_records_count > maxRecordsToDisplay) {
        voiceRecordsInfo.textContent = `Showing ${maxRecordsToDisplay} of ${data.voice_records_count} voice records`;
    } else {
        voiceRecordsInfo.textContent = `Showing all ${data.voice_records_count} voice records`;
    }

    // Display data records table
    const dataRecordsBody = document.getElementById('data-records-body');
    dataRecordsBody.innerHTML = '';

    const dataRecordsToDisplay = data.data_records.slice(0, maxRecordsToDisplay);

    dataRecordsToDisplay.forEach(record => {
        const row = document.createElement('tr');
        const eventTime = new Date(record.event_time).toLocaleString();
        const upMB = (record.up_bytes / (1024 * 1024)).toFixed(2);
        const downMB = (record.down_bytes / (1024 * 1024)).toFixed(2);
        
        row.innerHTML = `
            <td>${eventTime}</td>
            <td>${upMB}</td>
            <td>${downMB}</td>
            <td>${record.data_type || '-'}</td>
            <td>${record.tower_id || '-'}</td>
        `;
        dataRecordsBody.appendChild(row);
    });

    // Display data records info
    const dataRecordsInfo = document.getElementById('data-records-info');
    if (data.data_records_count > maxRecordsToDisplay) {
        dataRecordsInfo.textContent = `Showing ${maxRecordsToDisplay} of ${data.data_records_count} data records`;
    } else {
        dataRecordsInfo.textContent = `Showing all ${data.data_records_count} data records`;
    }

    // Show results section
    document.getElementById('results-section').style.display = 'block';
    window.scrollTo({ top: 0, behavior: 'smooth' });
}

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

// Event listeners
document.addEventListener('DOMContentLoaded', function() {
    setDefaultDates();

    document.getElementById('search-btn').addEventListener('click', searchUsageData);
    document.getElementById('export-btn').addEventListener('click', exportAsJSON);

    // Allow Enter key to trigger search
    document.getElementById('msisdn').addEventListener('keypress', function(e) {
        if (e.key === 'Enter') searchUsageData();
    });
});
