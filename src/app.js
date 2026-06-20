const { invoke, listen } = window.__TAURI__.tauri;
const { open } = window.__TAURI__.shell;

let currentFiles = [];
let isSearchMode = false;
let searchResults = [];
let unlistenScanProgress = null;

function formatSize(bytes) {
    const kb = 1024;
    const mb = kb * 1024;
    const gb = mb * 1024;
    const tb = gb * 1024;

    if (bytes >= tb) {
        return (bytes / tb).toFixed(2) + ' TB';
    } else if (bytes >= gb) {
        return (bytes / gb).toFixed(2) + ' GB';
    } else if (bytes >= mb) {
        return (bytes / mb).toFixed(2) + ' MB';
    } else if (bytes >= kb) {
        return (bytes / kb).toFixed(2) + ' KB';
    }
    return bytes + ' B';
}

function formatDate(dateStr) {
    if (!dateStr) return '-';
    try {
        const date = new Date(dateStr);
        return date.toLocaleString('zh-CN', {
            year: 'numeric',
            month: '2-digit',
            day: '2-digit',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit'
        });
    } catch {
        return '-';
    }
}

function showToast(message, type = 'info') {
    const toast = document.getElementById('toast');
    toast.textContent = message;
    toast.className = `toast ${type}`;

    setTimeout(() => {
        toast.className = `toast ${type}`;
    }, 10);

    setTimeout(() => {
        toast.className = 'toast hidden';
    }, 3000);
}

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

function renderFileList() {
    const tbody = document.getElementById('fileTableBody');
    const files = isSearchMode ? searchResults : currentFiles;
    const badge = document.getElementById('listBadge');

    badge.textContent = files.length;

    if (files.length === 0) {
        tbody.innerHTML = `
            <tr class="empty-row">
                <td colspan="5">
                    <div class="empty-state">
                        <span class="empty-icon">📂</span>
                        <p>${isSearchMode ? '没有找到匹配的文件' : '暂无文件，请先扫描目录'}</p>
                    </div>
                </td>
            </tr>
        `;
        return;
    }

    tbody.innerHTML = files.map(file => `
        <tr>
            <td>
                <span class="file-name" title="${escapeHtml(file.file_path)}">
                    ${escapeHtml(file.file_name)}
                </span>
            </td>
            <td>${formatSize(file.file_size)}</td>
            <td>${escapeHtml(file.mime_type)}</td>
            <td class="file-hash" title="${escapeHtml(file.hash_sha256)}">
                ${file.hash_sha256.substring(0, 16)}...
            </td>
            <td>${formatDate(file.last_modified)}</td>
        </tr>
    `).join('');
}

function updateProgressBar(percent, text) {
    const progress = document.getElementById('scanProgress');
    const fill = progress.querySelector('.progress-fill');
    const progressText = progress.querySelector('.progress-text');

    fill.style.animation = 'none';
    fill.style.width = Math.max(0, Math.min(100, percent)) + '%';
    progressText.textContent = text;
}

function resetProgressBar() {
    const progress = document.getElementById('scanProgress');
    const fill = progress.querySelector('.progress-fill');
    const progressText = progress.querySelector('.progress-text');

    fill.style.animation = '';
    fill.style.width = '';
    progressText.textContent = '正在扫描...';
}

async function selectDirectory() {
    try {
        const path = await invoke('select_directory');
        document.getElementById('sharedDir').value = path;

        await invoke('set_shared_directory', { path });
        showToast('共享目录已设置', 'success');

        await updateFileCount();
    } catch (e) {
        if (e !== '未选择目录') {
            showToast('选择目录失败: ' + e, 'error');
        }
    }
}

async function scanFiles() {
    const sharedDir = document.getElementById('sharedDir').value;
    if (!sharedDir) {
        showToast('请先选择共享目录', 'error');
        return;
    }

    const scanBtn = document.getElementById('scanBtn');
    const progress = document.getElementById('scanProgress');
    const resultDiv = document.getElementById('scanResult');

    scanBtn.disabled = true;
    resultDiv.classList.add('hidden');
    progress.classList.remove('hidden');
    resetProgressBar();
    updateProgressBar(5, '正在发现文件...');

    try {
        if (!unlistenScanProgress) {
            unlistenScanProgress = await listen('scan-progress', (event) => {
                const evt = event.payload;
                switch (evt.type) {
                    case 'Discovering':
                        updateProgressBar(
                            5,
                            `发现文件中... 已找到 ${evt.data.found} 个文件`
                        );
                        break;
                    case 'Hashing':
                        updateProgressBar(
                            5 + (evt.data.percent * 0.8),
                            `计算哈希中 ${evt.data.processed}/${evt.data.total} (${evt.data.percent.toFixed(1)}%) - ${evt.data.current_file}`
                        );
                        break;
                    case 'WritingDB':
                        updateProgressBar(
                            85 + (evt.data.percent * 0.15),
                            `写入数据库中 ${evt.data.written}/${evt.data.total} (${evt.data.percent.toFixed(1)}%)`
                        );
                        break;
                    case 'Finished':
                        updateProgressBar(100, '扫描完成');
                        break;
                    case 'Error':
                        updateProgressBar(100, '错误: ' + evt.data.message);
                        break;
                }
            });
        }

        const result = await invoke('scan_files');

        let html = `
            <strong>扫描完成！</strong><br>
            总文件数: ${result.total_files} |
            新增: ${result.new_files} |
            更新: ${result.updated_files} |
            删除: ${result.deleted_files} |
            耗时: ${result.duration_ms}ms
        `;

        if (result.errors && result.errors.length > 0) {
            html += `<br><br><strong>错误 (${result.errors.length}):</strong><br>`;
            html += result.errors.slice(0, 5).map(e => `• ${escapeHtml(e)}`).join('<br>');
            if (result.errors.length > 5) {
                html += `<br>... 还有 ${result.errors.length - 5} 个错误`;
            }
        }

        resultDiv.innerHTML = html;
        resultDiv.className = 'scan-result';
        resultDiv.classList.remove('hidden');

        showToast(`扫描完成，共 ${result.total_files} 个文件`, 'success');

        await loadAllFiles();
        await updateFileCount();

    } catch (e) {
        resultDiv.innerHTML = `<strong>扫描失败:</strong> ${escapeHtml(e)}`;
        resultDiv.className = 'scan-result error';
        resultDiv.classList.remove('hidden');
        showToast('扫描失败: ' + e, 'error');
    } finally {
        scanBtn.disabled = false;
        setTimeout(() => {
            progress.classList.add('hidden');
        }, 1500);
    }
}

async function clearIndex() {
    if (!confirm('确定要清空所有文件索引吗？此操作不可恢复。')) {
        return;
    }

    try {
        const count = await invoke('clear_index');
        showToast(`已清空 ${count} 个文件索引`, 'success');
        isSearchMode = false;
        searchResults = [];
        await loadAllFiles();
        await updateFileCount();
    } catch (e) {
        showToast('清空索引失败: ' + e, 'error');
    }
}

async function loadAllFiles() {
    try {
        currentFiles = await invoke('get_all_files');
        if (!isSearchMode) {
            renderFileList();
        }
    } catch (e) {
        console.error('加载文件列表失败:', e);
    }
}

async function updateFileCount() {
    try {
        const count = await invoke('get_file_count');
        document.getElementById('fileCount').textContent = `共 ${count} 个文件`;
    } catch (e) {
        console.error('获取文件数量失败:', e);
    }
}

async function performSearch() {
    const query = document.getElementById('searchInput').value.trim();

    if (!query) {
        isSearchMode = false;
        searchResults = [];
        renderFileList();
        return;
    }

    try {
        isSearchMode = true;
        searchResults = await invoke('search_files', { query, limit: 100 });
        renderFileList();
        showToast(`找到 ${searchResults.length} 个匹配文件`, 'success');
    } catch (e) {
        showToast('搜索失败: ' + e, 'error');
    }
}

function handleSearchKey(event) {
    if (event.key === 'Enter') {
        performSearch();
    }
}

async function startServer() {
    const portInput = document.getElementById('serverPort');
    const port = parseInt(portInput.value);

    if (port < 1024 || port > 65535) {
        showToast('端口号必须在 1024-65535 之间', 'error');
        return;
    }

    try {
        await invoke('set_server_port', { port });
    } catch (e) {
        showToast('设置端口失败: ' + e, 'error');
        return;
    }

    const startBtn = document.getElementById('startServerBtn');
    startBtn.disabled = true;

    try {
        const status = await invoke('start_file_server');
        updateServerUI(true, status.address);
        showToast('服务器启动成功', 'success');
    } catch (e) {
        showToast('启动服务器失败: ' + e, 'error');
        startBtn.disabled = false;
    }
}

async function stopServer() {
    try {
        await invoke('stop_file_server');
        updateServerUI(false, '');
        showToast('服务器已停止', 'success');
    } catch (e) {
        showToast('停止服务器失败: ' + e, 'error');
    }
}

async function openInBrowser() {
    const accessUrl = document.getElementById('accessUrl').textContent;
    if (accessUrl) {
        try {
            await open(accessUrl);
        } catch (e) {
            showToast('打开浏览器失败: ' + e, 'error');
        }
    }
}

function updateServerUI(isRunning, address) {
    const indicator = document.getElementById('statusIndicator');
    const statusText = document.getElementById('statusText');
    const startBtn = document.getElementById('startServerBtn');
    const stopBtn = document.getElementById('stopServerBtn');
    const openBtn = document.getElementById('openBrowserBtn');
    const serverInfo = document.getElementById('serverInfo');
    const accessUrl = document.getElementById('accessUrl');

    if (isRunning) {
        indicator.className = 'status-indicator status-online';
        statusText.textContent = '服务器运行中';
        startBtn.classList.add('hidden');
        stopBtn.classList.remove('hidden');
        openBtn.classList.remove('hidden');
        serverInfo.classList.remove('hidden');
        accessUrl.textContent = address;
    } else {
        indicator.className = 'status-indicator status-offline';
        statusText.textContent = '服务器未启动';
        startBtn.classList.remove('hidden');
        startBtn.disabled = false;
        stopBtn.classList.add('hidden');
        openBtn.classList.add('hidden');
        serverInfo.classList.add('hidden');
        accessUrl.textContent = '';
    }
}

async function loadLocalIp() {
    try {
        const ip = await invoke('get_local_ip_address');
        document.getElementById('localIp').value = ip;
    } catch (e) {
        document.getElementById('localIp').value = '获取失败';
        console.error('获取本地IP失败:', e);
    }
}

let unlistenTransferProgress = null;
let isSending = false;

async function selectReceiveDirectory() {
    try {
        const path = await invoke('select_directory');
        document.getElementById('receiveDir').value = path;
        await invoke('set_receive_directory', { path });
        showToast('接收目录已设置', 'success');
    } catch (e) {
        if (e !== '未选择目录') {
            showToast('选择目录失败: ' + e, 'error');
        }
    }
}

async function startReceiver() {
    const portInput = document.getElementById('receivePort');
    const port = parseInt(portInput.value);

    if (port < 1024 || port > 65535) {
        showToast('端口号必须在 1024-65535 之间', 'error');
        return;
    }

    const receiveDir = document.getElementById('receiveDir').value;
    if (!receiveDir) {
        showToast('请先选择接收目录', 'error');
        return;
    }

    try {
        await invoke('set_receive_port', { port });
    } catch (e) {
        showToast('设置端口失败: ' + e, 'error');
        return;
    }

    const startBtn = document.getElementById('startReceiverBtn');
    startBtn.disabled = true;

    try {
        const config = await invoke('start_receiver_service');
        updateReceiverUI(true);
        setupTransferProgressListener();
        showToast('文件接收器已启动', 'success');
    } catch (e) {
        showToast('启动接收器失败: ' + e, 'error');
        startBtn.disabled = false;
    }
}

async function stopReceiver() {
    try {
        await invoke('stop_receiver_service');
        updateReceiverUI(false);
        showToast('接收器已停止', 'success');
    } catch (e) {
        showToast('停止接收器失败: ' + e, 'error');
    }
}

function updateReceiverUI(isRunning) {
    const indicator = document.getElementById('receiverIndicator');
    const statusText = document.getElementById('receiverStatusText');
    const startBtn = document.getElementById('startReceiverBtn');
    const stopBtn = document.getElementById('stopReceiverBtn');

    if (isRunning) {
        indicator.className = 'status-indicator status-online';
        statusText.textContent = '运行中';
        startBtn.classList.add('hidden');
        stopBtn.classList.remove('hidden');
    } else {
        indicator.className = 'status-indicator status-offline';
        statusText.textContent = '未启动';
        startBtn.classList.remove('hidden');
        startBtn.disabled = false;
        stopBtn.classList.add('hidden');
    }
}

async function checkPeerOnline() {
    const host = document.getElementById('targetHost').value.trim();
    const port = parseInt(document.getElementById('targetPort').value);

    if (!host) {
        showToast('请输入目标电脑地址', 'error');
        return;
    }

    try {
        const online = await invoke('check_peer_online', { host, port });
        const indicator = document.getElementById('peerIndicator');
        const statusText = document.getElementById('peerStatusText');

        if (online) {
            indicator.className = 'status-indicator status-online';
            statusText.textContent = '在线';
            showToast('目标电脑在线', 'success');
        } else {
            indicator.className = 'status-indicator status-offline';
            statusText.textContent = '离线';
            showToast('目标电脑不在线，请检查地址和接收器是否启动', 'error');
        }
    } catch (e) {
        showToast('检测失败: ' + e, 'error');
    }
}

async function selectSendFile() {
    try {
        const path = await invoke('select_file');
        document.getElementById('sendFilePath').value = path;
    } catch (e) {
        if (e !== '未选择文件') {
            showToast('选择文件失败: ' + e, 'error');
        }
    }
}

async function sendFileToPeer() {
    if (isSending) {
        showToast('已有文件正在发送中', 'error');
        return;
    }

    const host = document.getElementById('targetHost').value.trim();
    const port = parseInt(document.getElementById('targetPort').value);
    const filePath = document.getElementById('sendFilePath').value.trim();

    if (!host) {
        showToast('请输入目标电脑地址', 'error');
        return;
    }
    if (!filePath) {
        showToast('请选择要发送的文件', 'error');
        return;
    }

    const sendBtn = document.getElementById('sendFileBtn');
    const sendProgress = document.getElementById('sendProgress');

    isSending = true;
    sendBtn.disabled = true;
    sendProgress.classList.remove('hidden');
    setupTransferProgressListener();

    try {
        const result = await invoke('send_file_to_peer', {
            targetHost: host,
            targetPort: port,
            filePath: filePath
        });
        showToast('文件发送成功！', 'success');
    } catch (e) {
        showToast('发送失败: ' + e, 'error');
    } finally {
        isSending = false;
        sendBtn.disabled = false;
        setTimeout(() => {
            sendProgress.classList.add('hidden');
        }, 2000);
    }
}

function setupTransferProgressListener() {
    if (unlistenTransferProgress) return;
    
    unlistenTransferProgress = listen('transfer-progress', (event) => {
        const evt = event.payload;
        
        switch (evt.type) {
            case 'Started':
                if (evt.data.direction === 'receive') {
                    const receiveProgress = document.getElementById('receiveProgress');
                    receiveProgress.classList.remove('hidden');
                    updateTransferProgress('receive', 0, evt.data.file_name, `开始接收 ${evt.data.file_name} (${formatSize(evt.data.file_size)})`);
                }
                break;
                
            case 'Progress':
                const direction = detectDirection(evt.data);
                updateTransferProgress(
                    direction,
                    evt.data.percent,
                    evt.data.file_name,
                    `${formatSize(evt.data.transferred)} / ${formatSize(evt.data.total)} (${evt.data.percent.toFixed(1)}%) - ${evt.data.speed_mbps.toFixed(2)} MB/s`
                );
                break;
                
            case 'Finished':
                const finishDirection = detectDirection(evt.data);
                if (finishDirection === 'receive') {
                    const receiveProgress = document.getElementById('receiveProgress');
                    updateTransferProgress('receive', 100, evt.data.file_name, `接收完成: ${evt.data.file_name}`);
                    setTimeout(() => receiveProgress.classList.add('hidden'), 2000);
                    showToast(`文件已接收: ${evt.data.file_name}`, 'success');
                }
                break;
                
            case 'Error':
                const errDirection = detectDirection(evt.data);
                if (errDirection === 'receive') {
                    const receiveProgress = document.getElementById('receiveProgress');
                    updateTransferProgress('receive', 0, evt.data.file_name, `接收失败: ${evt.data.message}`);
                    setTimeout(() => receiveProgress.classList.add('hidden'), 3000);
                }
                showToast(`传输错误: ${evt.data.message}`, 'error');
                break;
        }
    });
}

function detectDirection(data) {
    if (data.direction) return data.direction;
    if (data.saved_path && data.duration_ms !== undefined) {
        return data.saved_path ? 'receive' : 'send';
    }
    return 'send';
}

function updateTransferProgress(direction, percent, fileName, text) {
    const progressDiv = direction === 'receive' 
        ? document.getElementById('receiveProgress')
        : document.getElementById('sendProgress');
    const fill = direction === 'receive'
        ? document.getElementById('receiveProgressFill')
        : document.getElementById('sendProgressFill');
    const progressText = direction === 'receive'
        ? document.getElementById('receiveProgressText')
        : document.getElementById('sendProgressText');

    fill.style.animation = 'none';
    fill.style.width = Math.max(0, Math.min(100, percent)) + '%';
    progressText.textContent = text;
}

async function loadReceiverConfig() {
    try {
        const config = await invoke('get_receive_config');
        document.getElementById('receiveDir').value = config.receive_dir;
        document.getElementById('receivePort').value = config.port;
        if (config.enabled) {
            updateReceiverUI(true);
            setupTransferProgressListener();
        }
    } catch (e) {
        console.error('加载接收配置失败:', e);
    }
}

async function loadInitialState() {
    try {
        const [status, sharedDir, port] = await Promise.all([
            invoke('get_server_status'),
            invoke('get_shared_directory'),
            invoke('get_server_port')
        ]);

        document.getElementById('sharedDir').value = sharedDir;
        document.getElementById('serverPort').value = port;

        if (status.is_running) {
            updateServerUI(true, status.address);
        }

        await loadAllFiles();
        await updateFileCount();
        await loadReceiverConfig();
    } catch (e) {
        console.error('加载初始状态失败:', e);
    }
}

document.addEventListener('DOMContentLoaded', async () => {
    await loadLocalIp();
    await loadInitialState();
});
