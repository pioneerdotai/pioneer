((initialTheme) => {
    if (window !== window.top) return;
    document.addEventListener("DOMContentLoaded", () => {
        const button = document.getElementById("close");
        if (!button) return;
        // Keep playback available if an older WebView cannot register the skin.
        if (!window.customElements?.get("video-skin")) {
            const video = document.querySelector("video");
            video.controls = true;
            document.querySelector("media-i18n").replaceWith(video);
        }
        const close = () => window.ipc.postMessage("close");
        button.addEventListener("click", close);
        document.addEventListener("keydown", event => {
            if (event.key !== "Escape" || event.repeat) return;
            // Let the browser leave native video fullscreen first.
            if (document.fullscreenElement || document.webkitFullscreenElement) return;
            event.preventDefault();
            event.stopPropagation();
            close();
        }, true);
        function applyTheme(detail) {
            document.documentElement.lang = detail.locale;
            document.querySelector("media-i18n")?.setAttribute("lang", detail.locale);
            const style = document.documentElement.style;
            style.setProperty("--background", detail.background);
            style.setProperty("--foreground", detail.foreground);
            button.title = detail.close;
            button.setAttribute("aria-label", detail.close);
        }
        applyTheme(initialTheme);
        window.addEventListener("pioneer-theme", event => applyTheme(event.detail));
        window.ipc.postMessage("ready");
    }, { once: true });
})(__INITIAL_THEME__);
