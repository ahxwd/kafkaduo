/* KafkaDuo 官网交互：导航、主题切换、灯箱与滚动状态。零依赖。 */
(function () {
  'use strict';

  var doc = document.documentElement;
  var body = document.body;
  var isZh = (doc.lang || '').toLowerCase().indexOf('zh') === 0;
  var L = isZh
    ? {
        openNav: '打开导航菜单',
        closeNav: '关闭导航菜单',
        toLight: '切换到浅色主题',
        toDark: '切换到深色主题'
      }
    : {
        openNav: 'Open navigation menu',
        closeNav: 'Close navigation menu',
        toLight: 'Switch to light theme',
        toDark: 'Switch to dark theme'
      };

  /* ---------- 1. 顶部栏滚动阴影 ---------- */
  var header = document.querySelector('.site-header');

  function onScrollHeader() {
    if (!header) return;
    header.classList.toggle('scrolled', window.scrollY > 8);
  }

  onScrollHeader();
  window.addEventListener('scroll', onScrollHeader, { passive: true });

  /* ---------- 2. 移动端导航 ---------- */
  var navToggle = document.getElementById('nav-toggle');
  var nav = document.getElementById('primary-nav');

  function setNavOpen(open) {
    if (!header || !navToggle) return;
    header.classList.toggle('nav-open', open);
    navToggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    navToggle.setAttribute('aria-label', open ? L.closeNav : L.openNav);
  }

  if (navToggle && header && nav) {
    navToggle.addEventListener('click', function () {
      setNavOpen(!header.classList.contains('nav-open'));
    });

    nav.addEventListener('click', function (event) {
      if (event.target.closest('a')) setNavOpen(false);
    });

    document.addEventListener('click', function (event) {
      if (!header.classList.contains('nav-open')) return;
      if (!header.contains(event.target)) setNavOpen(false);
    });

    document.addEventListener('keydown', function (event) {
      if (event.key === 'Escape' && header.classList.contains('nav-open')) {
        setNavOpen(false);
        navToggle.focus();
      }
    });

    window.addEventListener('resize', function () {
      if (window.innerWidth > 960) setNavOpen(false);
    });
  }

  /* ---------- 3. 主题切换 ---------- */
  var themeToggle = document.getElementById('theme-toggle');
  var themeQuery = window.matchMedia ? window.matchMedia('(prefers-color-scheme: dark)') : null;

  function effectiveTheme() {
    var explicit = doc.getAttribute('data-theme');
    if (explicit === 'light' || explicit === 'dark') return explicit;
    return themeQuery && themeQuery.matches ? 'dark' : 'light';
  }

  function syncThemeLabel() {
    if (!themeToggle) return;
    var dark = effectiveTheme() === 'dark';
    var label = dark ? L.toLight : L.toDark;
    themeToggle.setAttribute('aria-label', label);
    themeToggle.setAttribute('title', label);
  }

  if (themeToggle) {
    syncThemeLabel();

    themeToggle.addEventListener('click', function () {
      var next = effectiveTheme() === 'dark' ? 'light' : 'dark';
      doc.setAttribute('data-theme', next);
      try {
        localStorage.setItem('kafkaduo-site-theme', next);
      } catch (e) {
        /* 忽略存储失败 */
      }
      syncThemeLabel();
    });

    if (themeQuery) {
      var onSystemThemeChange = function () {
        if (!doc.hasAttribute('data-theme')) syncThemeLabel();
      };
      if (themeQuery.addEventListener) {
        themeQuery.addEventListener('change', onSystemThemeChange);
      } else if (themeQuery.addListener) {
        themeQuery.addListener(onSystemThemeChange);
      }
    }
  }

  /* ---------- 4. 导航高亮当前分区 ---------- */
  var navLinks = Array.prototype.slice.call(document.querySelectorAll('.nav a[href^="#"]'));
  var sections = navLinks
    .map(function (link) {
      var id = link.getAttribute('href').slice(1);
      var el = document.getElementById(id);
      return el ? { link: link, el: el } : null;
    })
    .filter(Boolean);

  function updateActiveNav() {
    if (!sections.length) return;
    var offset = (header ? header.offsetHeight : 0) + 120;
    var current = null;
    sections.forEach(function (item) {
      if (item.el.getBoundingClientRect().top <= offset) current = item;
    });
    sections.forEach(function (item) {
      var active = current === item;
      item.link.classList.toggle('active', active);
      if (active) {
        item.link.setAttribute('aria-current', 'location');
      } else {
        item.link.removeAttribute('aria-current');
      }
    });
  }

  if (sections.length) {
    var navTicking = false;
    window.addEventListener(
      'scroll',
      function () {
        if (navTicking) return;
        navTicking = true;
        window.requestAnimationFrame(function () {
          updateActiveNav();
          navTicking = false;
        });
      },
      { passive: true }
    );
    updateActiveNav();
  }

  /* ---------- 5. 截图灯箱 ---------- */
  var lightbox = document.getElementById('lightbox');
  var shots = Array.prototype.slice.call(document.querySelectorAll('[data-shot]'));

  if (lightbox && shots.length) {
    var lbImg = document.getElementById('lb-img');
    var lbTitle = document.getElementById('lb-title');
    var lbDesc = document.getElementById('lb-desc');
    var lbCount = document.getElementById('lb-count');
    var lbClose = lightbox.querySelector('[data-lb="close"]');
    var currentIndex = 0;
    var lastFocused = null;

    var slides = shots.map(function (btn) {
      var img = btn.querySelector('img');
      return {
        src: btn.getAttribute('data-shot'),
        title: btn.getAttribute('data-title') || '',
        desc: btn.getAttribute('data-desc') || '',
        alt: (img && img.getAttribute('alt')) || ''
      };
    });

    var renderSlide = function (index) {
      currentIndex = (index + slides.length) % slides.length;
      var slide = slides[currentIndex];
      lbImg.src = slide.src;
      lbImg.alt = slide.alt;
      lbTitle.textContent = slide.title;
      lbDesc.textContent = slide.desc;
      lbCount.textContent = currentIndex + 1 + ' / ' + slides.length;
    };

    var openLightbox = function (index) {
      lastFocused = document.activeElement;
      renderSlide(index);
      lightbox.hidden = false;
      body.style.overflow = 'hidden';
      if (lbClose) lbClose.focus();
    };

    var closeLightbox = function () {
      lightbox.hidden = true;
      body.style.overflow = '';
      lbImg.removeAttribute('src');
      if (lastFocused && typeof lastFocused.focus === 'function') lastFocused.focus();
    };

    shots.forEach(function (btn, index) {
      btn.addEventListener('click', function () {
        openLightbox(index);
      });
    });

    lightbox.addEventListener('click', function (event) {
      var actionEl = event.target.closest('[data-lb]');
      if (actionEl) {
        var action = actionEl.getAttribute('data-lb');
        if (action === 'close') closeLightbox();
        if (action === 'prev') renderSlide(currentIndex - 1);
        if (action === 'next') renderSlide(currentIndex + 1);
        return;
      }
      if (event.target === lightbox) closeLightbox();
    });

    document.addEventListener('keydown', function (event) {
      if (lightbox.hidden) return;
      if (event.key === 'Escape') {
        closeLightbox();
      } else if (event.key === 'ArrowLeft') {
        renderSlide(currentIndex - 1);
      } else if (event.key === 'ArrowRight') {
        renderSlide(currentIndex + 1);
      } else if (event.key === 'Tab') {
        /* 简易焦点循环：把焦点限制在灯箱内 */
        var focusables = lightbox.querySelectorAll('button');
        var first = focusables[0];
        var last = focusables[focusables.length - 1];
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    });
  }
})();
