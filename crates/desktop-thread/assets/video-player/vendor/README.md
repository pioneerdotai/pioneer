# Video.js

Pioneer embeds the default Video.js player and skin from [@videojs/cdn 10.9.0](https://www.npmjs.com/package/@videojs/cdn/v/10.9.0).
The browser bundle includes the imported modules and locale packs. The desktop build reads it directly with `include_bytes!`.

To refresh the bundle, copy `LICENSE-2.0.txt` to a temporary directory, run the commands below there, and copy `video.min.js` and `VIDEOJS-NOTICE` back here. The banner keeps the attribution and license in the shipped app.

```sh
npm pack --ignore-scripts @videojs/cdn@10.9.0
tar -xzf videojs-cdn-10.9.0.tgz
cp package/LICENSE VIDEOJS-NOTICE
notice="$(printf '/*! Video.js 10.9.0 bundled and minified for Pioneer.\n'; cat VIDEOJS-NOTICE LICENSE-2.0.txt; printf '\n */')"
npx --yes esbuild@0.28.2 package/video.js --bundle --format=iife --platform=browser --target=safari16.4,chrome110 --minify --legal-comments=inline --banner:js="$notice" --outfile=video.min.js
```

The original package is distributed under the Apache License 2.0. The local copy is bundled and minified with esbuild.
