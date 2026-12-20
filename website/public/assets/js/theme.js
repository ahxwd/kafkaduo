/* 在首屏绘制前应用已保存的主题偏好，避免闪烁；无保存时由 CSS 跟随系统。 */
(function () {
  var doc = document.documentElement;
  doc.classList.add('js');
  try {
    var saved = localStorage.getItem('kafkaduo-site-theme');
    if (saved === 'light' || saved === 'dark') {
      doc.setAttribute('data-theme', saved);
    }
  } catch (e) {
    /* localStorage 不可用时保持跟随系统 */
  }
})();
