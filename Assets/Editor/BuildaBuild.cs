using System.IO;
using System.IO.Compression;
using UnityEditor;
using UnityEditor.Build.Reporting;
using UnityEditor.SceneManagement;
using UnityEngine;
using UnityEngine.Rendering;
using UnityEngine.SceneManagement;

namespace Jupiter2011.Editor
{
    /// <summary>
    /// Editor helper: apply the required Builda WebGL settings, create a minimal scene,
    /// and build + zip the WebGL bundle with index.html at the zip root.
    /// Run from a machine with the Unity WebGL Build Support module installed.
    /// </summary>
    public static class BuildaBuild
    {
        const string ScenePath = "Assets/Scenes/Main.unity";
        const string BuildDir = "builds/webgl";
        const string ZipPath = "builds/jupiter-2011-webgl.zip";

        [MenuItem("Builda/1. Apply WebGL Settings")]
        public static void ApplySettings()
        {
            PlayerSettings.WebGL.template = "PROJECT:Builda";
            PlayerSettings.WebGL.compressionFormat = WebGLCompressionFormat.Brotli;
            PlayerSettings.WebGL.decompressionFallback = true;
            PlayerSettings.WebGL.memorySize = 1024;
            PlayerSettings.WebGL.dataCaching = true;
            PlayerSettings.WebGL.exceptionSupport = WebGLExceptionSupport.ExplicitlyThrownExceptionsOnly;
            PlayerSettings.colorSpace = ColorSpace.Gamma;
            PlayerSettings.runInBackground = true;

            // Keep instancing variants (runtime-created materials must render on WebGL).
            var gs = GraphicsSettings.GetGraphicsSettings();
            if (gs != null)
            {
                var so = new SerializedObject(gs);
                var prop = so.FindProperty("m_InstancingStripping");
                if (prop != null) { prop.intValue = 2; so.ApplyModifiedProperties(); }
            }

            Debug.Log("[Builda] WebGL settings applied (template=Builda, Brotli + fallback, instancing keep-all).");
        }

        [MenuItem("Builda/2. Create Scene")]
        public static void CreateScene()
        {
            if (!Directory.Exists("Assets/Scenes")) Directory.CreateDirectory("Assets/Scenes");
            var scene = EditorSceneManager.NewScene(NewSceneSetup.EmptyScene, NewSceneMode.Single);
            // The game bootstraps itself via [RuntimeInitializeOnLoadMethod]; an empty scene suffices.
            EditorSceneManager.SaveScene(scene, ScenePath);
            EditorBuildSettings.scenes = new[] { new EditorBuildSettingsScene(ScenePath, true) };
            Debug.Log("[Builda] Scene created at " + ScenePath);
        }

        [MenuItem("Builda/3. Build WebGL Zip")]
        public static void BuildWebGLZip()
        {
            BuildHeadless();
        }

        /// <summary>
        /// Headless entry for CI (GameCI / GitHub Actions). Invoked via:
        ///   unity-editor -batchmode -nographics -quit \
        ///     -executeMethod Jupiter2011.Editor.BuildaBuild.BuildWebGLHeadless
        /// Builds WebGL, zips it, and exits non-zero on failure so the runner fails the job.
        /// </summary>
        public static void BuildWebGLHeadless()
        {
            bool ok = BuildHeadless();
            if (Application.isBatchMode)
                EditorApplication.Exit(ok ? 0 : 1);
        }

        static bool BuildHeadless()
        {
            try
            {
                ApplySettings();
                if (!File.Exists(ScenePath)) CreateScene();

                var scenes = new[] { ScenePath };
                var opts = new BuildPlayerOptions
                {
                    scenes = scenes,
                    locationPathName = BuildDir,
                    target = BuildTarget.WebGL,
                    options = BuildOptions.None,
                };

                var report = BuildPipeline.BuildPlayer(opts);
                if (report.summary.result != BuildResult.Succeeded)
                {
                    Debug.LogError("[Builda] WebGL build failed: " + report.summary.result);
                    return false;
                }

                ZipBuild();
                return true;
            }
            catch (System.Exception e)
            {
                Debug.LogError("[Builda] Build threw: " + e);
                return false;
            }
        }

        static void ZipBuild()
        {
            if (File.Exists(ZipPath)) File.Delete(ZipPath);
            // index.html must be at the zip root → zip the contents of BuildDir.
            ZipFile.CreateFromDirectory(BuildDir, ZipPath, System.IO.Compression.CompressionLevel.Optimal, false);
            Debug.Log("[Builda] WebGL zip written to " + Path.GetFullPath(ZipPath));
            Debug.Log("[Builda] Next: run  ./.builda-agent/builda publish " + ZipPath);
        }
    }
}
