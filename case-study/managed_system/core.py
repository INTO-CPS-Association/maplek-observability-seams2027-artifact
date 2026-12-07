"""MANAGED SYSTEM core - hardware-agnostic screw-detection primitives.

`ScrewDetectionCore` is the managed system's application layer AND its
touchpoint surface for the managing system (MAPLE-K, `managing_system/`):

    PROBES     capture(), detect(), append_rolling_image(),
               list_rolling_images(), log_knowledge()
    EFFECTORS  swap_model()

The managing system calls ONLY these methods (via the CORE singleton injected
with set_core() at the composition root). Everything below them is internal:
hardware access is funnelled through the injected adapters
(`managed_system/adapters/`: sim | real | lightbox) that satisfy the
interfaces documented below. Nothing in this package knows MAPLE-K exists.

Adaptation POLICY (entropy threshold, window size, candidate model, replan
budget) deliberately does NOT live here - it belongs to the managing system
(`managing_system/config.yaml`, Adaptation_Config).
"""

import enum
import os
import shutil
import time
from collections import namedtuple


# ---------------------------------------------------------------------------
# Domain types used by every layer.
# ---------------------------------------------------------------------------
# Values are the trained YOLO class ids (same order as the original
# python/screwSegmentation.py): 0=holder, 1=noscrew, 2=screw. RealDetector
# passes model labels through unchanged, so these MUST stay in model order.
class DetectionClasses(enum.Enum):
    HOLDER = 0
    NOSCREW = 1
    SCREW = 2


class DetectionModels(enum.Enum):
    PC_CLOSEUP = 1
    SCREW_FIXTURE = 2
    SCREEN_AND_SCREEN_FRAME = 3
    PC_TOPVIEW = 4


DetectionResult = namedtuple(
    "DetectionResult", ["label", "box", "score", "mask", "entropy"]
)


def filter_detections_within_holders(detection_results):
    """Keep holders; keep screw/noscrew detections only when their bbox center
    lies inside a detected holder. Any other label is dropped.

    Port of the original filter_out_detections_not_within_holders() from
    python/screwSegmentation.py.
    """
    holders = [
        r for r in detection_results
        if r.label == DetectionClasses.HOLDER.value and r.box is not None
    ]
    filtered = []
    for result in detection_results:
        if result.label == DetectionClasses.HOLDER.value:
            filtered.append(result)
        elif result.label in (DetectionClasses.SCREW.value,
                              DetectionClasses.NOSCREW.value):
            center_x = (result.box[0] + result.box[2]) / 2
            center_y = (result.box[1] + result.box[3]) / 2
            for holder in holders:
                hx1, hy1, hx2, hy2 = holder.box
                if hx1 <= center_x <= hx2 and hy1 <= center_y <= hy2:
                    filtered.append(result)
                    break
    return filtered


# ---------------------------------------------------------------------------
# Adapter interfaces - the contract Layer 1 must satisfy.
#
# There is no abstract base class on purpose (Python duck-typing is enough).
# Any object whose attributes match these signatures can be injected.
# ---------------------------------------------------------------------------
#
#   class CameraAdapter:
#       def get_color_image(self) -> np.ndarray  # BGR uint8, HxWx3
#       def get_depth_snapshot(self) -> dict | None      # OPTIONAL; aligned to
#           # the last color frame: {"depth_image": np.ndarray uint16 HxW,
#           #  "fx","fy","ppx","ppy": float, "depth_units": float}
#           # Required only if the coord-transform helpers are used.
#
#   class RTDEAdapter:
#       def get_tcp_pose(self) -> dict           # {"x","y","z","rx","ry","rz"}
#
#   class DetectorAdapter:
#       model_id: int                            # currently deployed model
#       def detect(self, image, model_id) -> tuple[list[DetectionResult],
#                                                  float | None]
#           # returns (all detections, screw/noscrew entropy or None)
#
# ---------------------------------------------------------------------------


class ScrewDetectionCore:
    """Application-layer primitives that the MAPLE-K nodes call into.

    Hardware access is fully abstracted behind the three injected adapters.
    Swap sim adapters for real ones without touching this file or Layer 3.
    """

    def __init__(self, camera, rtde, detector, out_dir="./_sim_out",
                 calib_folder=None):
        self.camera = camera
        self.rtde = rtde
        self.detector = detector

        self.out_dir = out_dir
        self.rolling_dir = os.path.join(out_dir, "entropy_rolling_average_images")
        self.capture_dir = os.path.join(out_dir, "real_time_detection_images")
        os.makedirs(self.rolling_dir, exist_ok=True)
        os.makedirs(self.capture_dir, exist_ok=True)

        self.knowledge_log_path = os.path.join(out_dir, "knowledge_log.csv")

        # Hand-eye calibration (needed only for the coord-transform helpers).
        # `calib_folder` is the CalibData directory that holds
        # FinalTransforms/T_cam2gripper_Method_1.npz - same layout as the
        # original python/screwSegmentation.py expects.
        self.calib_folder = calib_folder
        self.T_cam2gripper = (
            self._load_T_cam2gripper(calib_folder) if calib_folder else None
        )

        # Depth snapshot taken alongside the last captured color frame
        # (populated by `capture()` when the camera adapter supports it).
        self.last_depth = None

    # --- cv2 lazy import so the module works without OpenCV ----------------
    @staticmethod
    def _cv2():
        import cv2
        return cv2

    # --- MONITOR primitive -------------------------------------------------
    def capture(self, detection_type):
        """Grab a frame from the injected camera and persist it to disk.

        Returns a JSON-friendly reference the Monitor node can drop into
        the FrameRef knowledge object.
        """
        cv2 = self._cv2()
        frame = self.camera.get_color_image()
        # Snapshot the aligned depth frame taken with this color frame so the
        # coord-transform helpers work on data from the same instant.
        get_depth = getattr(self.camera, "get_depth_snapshot", None)
        self.last_depth = get_depth() if get_depth is not None else None
        timestamp = time.strftime("%Y%m%d_%H%M%S") + f"_{int(time.time()*1000) % 1000:03d}"
        frame_path = os.path.join(
            self.capture_dir, f"new_image_{detection_type}_{timestamp}.jpg"
        )
        cv2.imwrite(frame_path, frame)

        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        brightness = float(gray.mean())
        return {
            "frame_path": frame_path,
            "timestamp": timestamp,
            "brightness": brightness,
        }

    # --- model routing policy ---------------------------------------------
    #
    # Two mechanisms decide which model runs:
    #   * The *task* (detection_type) picks a base model - topview / screen /
    #     fixture / closeup - exactly like the original change_active_model().
    #   * The MAPLE-K entropy loop only adapts the CLOSEUP task, swapping
    #     between its lighting-calibrated variants (ids 1 <-> 2).
    #
    # A detector MAY expose `ADAPTIVE_DETECTION_TYPES` (set[str]) and
    # `DETECTION_TYPE_TO_MODEL` (dict[str,int]). The SimulatedDetector exposes
    # neither, so the sim keeps its old behaviour: every frame is "adaptive"
    # and always uses the MAPLE-K-owned active model id.
    def adaptive_model_ids(self):
        """Approved interchangeable variants, never fixed task-routing models.

        Adapters may narrow the set. Existing adapters use variants 1 and 2;
        scripted legacy detectors retain that compatibility default.
        """
        ids = getattr(self.detector, "ADAPTIVE_MODEL_IDS", (1, 2))
        loaded = getattr(self.detector, "_models", None)
        return tuple(mid for mid in ids if loaded is None or mid in loaded)

    def is_adaptive(self, detection_type):
        """True if the MAPLE-K swap loop should run for this detection type."""
        adaptive = getattr(self.detector, "ADAPTIVE_DETECTION_TYPES", None)
        return adaptive is None or detection_type in adaptive

    def resolve_model_id(self, detection_type, active_model_id):
        """Which model id to detect with for this task.

        Closeup (adaptive) -> whatever MAPLE-K currently has active (1 or 2).
        Other tasks        -> the fixed model bound to that detection type.
        """
        if self.is_adaptive(detection_type):
            return active_model_id
        mapping = getattr(self.detector, "DETECTION_TYPE_TO_MODEL", {})
        return mapping.get(detection_type, active_model_id)

    # --- ANALYZE / LEGITIMATE primitive -----------------------------------
    def detect(self, frame_path, model_id):
        """Run detection + UQ through the injected detector.

        The image is read from disk (not passed through the knowledge store)
        so this same method serves both Analyze (live frame) and Legitimate
        (rolling frames re-scored with a candidate model).
        """
        cv2 = self._cv2()
        image = cv2.imread(frame_path)
        return self.detector.detect(image, model_id)

    def append_rolling_image(self, frame_path, window):
        """Keep only the newest `window` frames in the rolling dir. The window
        size is managing-system policy, so the caller passes it in."""
        dst = os.path.join(self.rolling_dir, os.path.basename(frame_path))
        shutil.copyfile(frame_path, dst)
        images = sorted(os.listdir(self.rolling_dir))
        while len(images) > window:
            os.remove(os.path.join(self.rolling_dir, images.pop(0)))

    # --- EXECUTE effector ---------------------------------------------------
    def swap_model(self, model_id):
        """EFFECTOR: deploy a different detection model (called by Execute)."""
        self.detector.model_id = model_id

    def list_rolling_images(self):
        return [
            os.path.join(self.rolling_dir, n)
            for n in sorted(os.listdir(self.rolling_dir))
        ]

    # --- coordinate transforms (ported from python/screwSegmentation.py) ---
    #
    # Pipeline: image point (px) -> camera frame (m, via aligned depth +
    # intrinsics) -> robot base frame (via TCP pose + hand-eye calibration).
    # These are what `get_detected_object_coords` on the XMLRPC bridge uses to
    # answer the UR pendant.

    @staticmethod
    def _load_T_cam2gripper(calib_folder):
        import numpy as np
        path = os.path.join(calib_folder, "FinalTransforms",
                            "T_cam2gripper_Method_1.npz")
        return np.load(path)["arr_0"]

    def get_translation_T_cam2gripper(self):
        """xyz translation of the hand-eye calibration (pendant RPC helper)."""
        if self.T_cam2gripper is None:
            raise RuntimeError("No calibration loaded (calib_folder not set).")
        return [float(x) for x in self.T_cam2gripper[:3, 3]]

    def pose_to_transformation_matrix(self, pose):
        """[x,y,z,rx,ry,rz] (axis-angle) -> 4x4 homogeneous transform."""
        import numpy as np
        cv2 = self._cv2()
        pose = np.asarray(pose, dtype=float)
        tvec = pose[:3]
        rvec = pose[3:]
        R = cv2.Rodrigues(rvec)[0]
        T = np.concatenate((R, tvec[:, None]), axis=1)
        T = np.concatenate((T, np.array([[0, 0, 0, 1]])), axis=0)
        return T

    def img_point_to_cam_point(self, image_point, view="close"):
        """2D image point -> 3D point (m) in the camera frame.

        Uses the aligned depth image snapshotted at capture() time. Zero-depth
        pixels fall back to per-view defaults; 'close' always uses the fixed
        measured height - identical to the original implementation.
        """
        import numpy as np
        if self.last_depth is None:
            raise RuntimeError(
                "No depth snapshot available - the camera adapter must provide "
                "get_depth_snapshot() for coordinate transforms."
            )
        depth = self.last_depth
        depth_value = depth["depth_image"][int(image_point[1]), int(image_point[0])]
        if view == "highest":
            if depth_value == 0:
                depth_value = 550
        elif view == "top":
            if depth_value == 0:
                depth_value = 350
        elif view == "close":
            depth_value = 165
            # Measured height from cam bottom to hole at each corner: 152-153

        # Convert the 2D image point to 3D camera coordinates
        z = depth_value * depth["depth_units"]
        x = (image_point[0] - depth["ppx"]) * z / depth["fx"]
        y = (image_point[1] - depth["ppy"]) * z / depth["fy"]
        return np.array([x, y, z])

    def calc_img_point_to_base_frame(self, image_point, tcp_pose, view="close"):
        """Image point (px) -> 3D point (m) in the robot base frame.

        `tcp_pose` is the robot pose [x,y,z,rx,ry,rz] at the moment the image
        was taken (the pendant passes it into take_new_image_and_detect).
        """
        import numpy as np
        if self.T_cam2gripper is None:
            raise RuntimeError("No calibration loaded (calib_folder not set).")

        # Check the image point is within the frame
        img_h, img_w = self.last_depth["depth_image"].shape[:2]
        if (image_point[0] < 0 or image_point[0] >= img_w
                or image_point[1] < 0 or image_point[1] >= img_h):
            print("Image point is outside the image frame")
            return None

        T_base2gripper = self.pose_to_transformation_matrix(tcp_pose)
        cam_point = self.img_point_to_cam_point(image_point, view)
        P_cam = np.append(cam_point, [1])

        # Camera frame expressed in the base frame, then the point itself.
        T_base2cam = T_base2gripper @ np.linalg.inv(self.T_cam2gripper)
        cam_coord_in_base_frame = T_base2cam @ P_cam
        return cam_coord_in_base_frame[:3]

    @staticmethod
    def get_center_of_bbox(bbox):
        """Pixel centroid of an oriented bbox's 4 corner points."""
        import numpy as np
        center = np.mean(bbox, axis=0)
        return [int(center[0]), int(center[1])]

    def get_screen_coords(self, obj_type, tcp_pose, camera_view="close"):
        """Base-frame coords for the segmentation model's screen/screen_frame
        detections. `obj_type` is one of 'screen', 'screen_frame',
        'screen_center', 'screen_frame_center'.

        Port of the original's get_detected_object_coords_list() branches for
        the seg model: 'screen'/'screen_frame' return the 4 oriented-bbox
        corners (base frame), the '_center' variants return a single centroid
        point. Reads `last_oriented_bbox_screen(_frame)` off the detector,
        populated by RealDetector._detect_segmentation() on the last cycle.
        """
        screen = getattr(self.detector, "last_oriented_bbox_screen", [])
        screen_frame = getattr(self.detector, "last_oriented_bbox_screen_frame", [])

        if obj_type == "screen":
            bbox_list = screen
        elif obj_type == "screen_frame":
            bbox_list = screen_frame
        elif obj_type == "screen_center":
            if not screen:
                return []
            return self.get_coordinates_list(
                [self.get_center_of_bbox(screen[0])], tcp_pose, camera_view=camera_view)
        elif obj_type == "screen_frame_center":
            if not screen_frame:
                return []
            return self.get_coordinates_list(
                [self.get_center_of_bbox(screen_frame[0])], tcp_pose, camera_view=camera_view)
        else:
            raise ValueError(f"Invalid obj_type {obj_type!r}.")

        if not bbox_list:
            return []
        return self.get_coordinates_list(bbox_list[0], tcp_pose, camera_view=camera_view)

    def get_coordinates_list(self, bbox_centers, tcp_pose, camera_view="close"):
        """Transform bbox centers to base-frame coords, sorted and flattened
        exactly like the original (sort by y with tolerance, then x)."""
        coordinates_list = []
        for center in bbox_centers:
            coord = self.calc_img_point_to_base_frame(center, tcp_pose, view=camera_view)
            if coord is not None:
                coordinates_list.append([float(x) for x in coord])

        tolerance = 0.1
        coordinates_list = sorted(
            coordinates_list,
            key=lambda c: (round(c[1] / tolerance) * tolerance, c[0]),
        )
        # flatten [[x,y,z], ...] -> [x,y,z,x,y,z,...] (URScript-friendly)
        return [item for sublist in coordinates_list for item in sublist]

    # --- KNOWLEDGE primitive ----------------------------------------------
    def log_knowledge(self, timestamp, frame_ref, detections):
        import csv
        new_file = not os.path.exists(self.knowledge_log_path)
        with open(self.knowledge_log_path, "a", newline="") as f:
            writer = csv.writer(f)
            if new_file:
                writer.writerow(["timestamp", "brightness", "active_model",
                                 "num_detections", "screw_entropy"])
            screw_entropy = next(
                (d["entropy"] for d in detections
                 if d["label"] in (DetectionClasses.SCREW.value,
                                   DetectionClasses.NOSCREW.value)
                 and d["entropy"] is not None),
                None,
            )
            writer.writerow([
                timestamp,
                f"{frame_ref.get('brightness', 0):.2f}",
                self.detector.model_id,
                len(detections),
                f"{screw_entropy:.4f}" if screw_entropy is not None else "",
            ])


# ---------------------------------------------------------------------------
# Shared-instance singleton.
#
# The composition root (simulation.py / real_main.py / lightbox_main.py)
# builds the core with the adapters it wants and calls set_core(core) once.
# Every MAPLE-K node then reads it via `managed_system.core.CORE`. Nodes must
# NOT `from managed_system.core import CORE` (that binds the name at import
# time when CORE is still None) - they must reference the module attribute
# (`from managed_system import core as ss; ss.CORE`) so it sees the value set
# later.
# ---------------------------------------------------------------------------
CORE: "ScrewDetectionCore | None" = None


def set_core(core):
    global CORE
    CORE = core
