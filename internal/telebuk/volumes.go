package telebuk

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"

	"github.com/simonsickle/s8k/internal/dcte"
)

// file is one file of a generated volume.
type file struct {
	data []byte
	mode fs.FileMode
}

// setupVolumes makes every volume of a pod exist on the disk and returns where
// each one is. It is called again and again; only the first call may create
// things, later ones refresh generated files whose source has changed.
func (k *Kubelet) setupVolumes(pod *corev1.Pod, dir, ip string, first bool) (map[string]string, error) {
	out := map[string]string{}
	var fsGroup *int64
	if sc := pod.Spec.SecurityContext; sc != nil {
		fsGroup = sc.FSGroup
	}
	if first {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		path := filepath.Join(dir, "volumes", v.Name)
		out[v.Name] = path
		var files map[string]file
		var err error
		switch {
		case v.EmptyDir != nil:
			if !first {
				continue
			}
			err = emptyDir(path, v.EmptyDir, fsGroup)
		case v.HostPath != nil:
			out[v.Name] = v.HostPath.Path
			if first {
				err = hostPath(v.HostPath)
			}
		case v.PersistentVolumeClaim != nil:
			var src string
			if src, err = k.claimPath(pod.Namespace, v.PersistentVolumeClaim.ClaimName); err == nil {
				out[v.Name] = src
				if first && fsGroup != nil {
					err = own(src, *fsGroup, true)
				}
			}
		case v.Ephemeral != nil:
			// Ephemeral claims are named after the pod by the controller.
			var src string
			if src, err = k.claimPath(pod.Namespace, pod.Name+"-"+v.Name); err == nil {
				out[v.Name] = src
			}
		case v.ConfigMap != nil:
			files, err = k.configMapFiles(pod, v.ConfigMap.Name, v.ConfigMap.Items, v.ConfigMap.Optional, *v.ConfigMap.DefaultMode)
		case v.Secret != nil:
			files, err = k.secretFiles(pod, v.Secret.SecretName, v.Secret.Items, v.Secret.Optional, *v.Secret.DefaultMode)
		case v.DownwardAPI != nil:
			files, err = downwardFiles(pod, v.DownwardAPI.Items, ip, *v.DownwardAPI.DefaultMode)
		case v.Projected != nil:
			files, err = k.projectedFiles(pod, v.Projected, ip)
		default:
			err = errors.New("unsupported volume type; the only storage here is the disk")
		}
		if err != nil {
			return nil, fmt.Errorf("MountVolume.SetUp failed for volume %q : %w", v.Name, err)
		}
		if files != nil {
			if err := writeFiles(path, files, fsGroup); err != nil {
				return nil, fmt.Errorf("volume %q: %w", v.Name, err)
			}
		}
	}
	return out, nil
}

func emptyDir(path string, src *corev1.EmptyDirVolumeSource, fsGroup *int64) error {
	if err := os.MkdirAll(path, 0o777); err != nil {
		return err
	}
	if err := os.Chmod(path, 0o777); err != nil {
		return err
	}
	if src.Medium == corev1.StorageMediumMemory && !isMountPoint(path) {
		opts := "mode=0777"
		if src.SizeLimit != nil && src.SizeLimit.Value() > 0 {
			opts += fmt.Sprintf(",size=%d", src.SizeLimit.Value())
		}
		if err := unix.Mount("tmpfs", path, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, opts); err != nil {
			return fmt.Errorf("mounting tmpfs: %w", err)
		}
	}
	if fsGroup != nil {
		return own(path, *fsGroup, true)
	}
	return nil
}

func hostPath(src *corev1.HostPathVolumeSource) error {
	t := corev1.HostPathUnset
	if src.Type != nil {
		t = *src.Type
	}
	st, err := os.Stat(src.Path)
	switch t {
	case corev1.HostPathUnset, corev1.HostPathDirectoryOrCreate:
		if errors.Is(err, fs.ErrNotExist) {
			return os.MkdirAll(src.Path, 0o755)
		}
		if err == nil && t == corev1.HostPathDirectoryOrCreate && !st.IsDir() {
			return fmt.Errorf("hostPath type check failed: %s is not a directory", src.Path)
		}
	case corev1.HostPathFileOrCreate:
		if errors.Is(err, fs.ErrNotExist) {
			return os.WriteFile(src.Path, nil, 0o644)
		}
		if err == nil && !st.Mode().IsRegular() {
			return fmt.Errorf("hostPath type check failed: %s is not a file", src.Path)
		}
	default:
		if err != nil {
			return err
		}
		ok := map[corev1.HostPathType]bool{
			corev1.HostPathDirectory: st.IsDir(),
			corev1.HostPathFile:      st.Mode().IsRegular(),
			corev1.HostPathSocket:    st.Mode()&fs.ModeSocket != 0,
			corev1.HostPathCharDev:   st.Mode()&fs.ModeCharDevice != 0,
			corev1.HostPathBlockDev:  st.Mode()&fs.ModeDevice != 0 && st.Mode()&fs.ModeCharDevice == 0,
		}[t]
		if !ok {
			return fmt.Errorf("hostPath type check failed: %s is not a %s", src.Path, t)
		}
	}
	return err
}

// claimPath finds the directory behind a PersistentVolumeClaim.
func (k *Kubelet) claimPath(ns, name string) (string, error) {
	c, ok := dcte.Get[*corev1.PersistentVolumeClaim](k.store, ns, name)
	if !ok {
		return "", fmt.Errorf("persistentvolumeclaim %q not found", name)
	}
	if c.Status.Phase != corev1.ClaimBound {
		return "", fmt.Errorf("persistentvolumeclaim %q is not bound yet", name)
	}
	pv, ok := dcte.Get[*corev1.PersistentVolume](k.store, "", c.Spec.VolumeName)
	if !ok {
		return "", fmt.Errorf("persistentvolume %q not found", c.Spec.VolumeName)
	}
	switch {
	case pv.Spec.HostPath != nil:
		return pv.Spec.HostPath.Path, os.MkdirAll(pv.Spec.HostPath.Path, 0o777)
	case pv.Spec.Local != nil:
		_, err := os.Stat(pv.Spec.Local.Path)
		return pv.Spec.Local.Path, err
	}
	return "", fmt.Errorf("persistentvolume %q is not on this computer", pv.Name)
}

func pickItems(all map[string][]byte, items []corev1.KeyToPath, optional *bool, mode int32, what string) (map[string]file, error) {
	out := map[string]file{}
	if len(items) == 0 {
		for name, b := range all {
			out[name] = file{b, fs.FileMode(mode)}
		}
		return out, nil
	}
	for _, it := range items {
		b, ok := all[it.Key]
		if !ok {
			if optional != nil && *optional {
				continue
			}
			return nil, fmt.Errorf("%s references non-existent key: %s", what, it.Key)
		}
		m := mode
		if it.Mode != nil {
			m = *it.Mode
		}
		out[it.Path] = file{b, fs.FileMode(m)}
	}
	return out, nil
}

func (k *Kubelet) configMapFiles(pod *corev1.Pod, name string, items []corev1.KeyToPath, optional *bool, mode int32) (map[string]file, error) {
	cm, ok := dcte.Get[*corev1.ConfigMap](k.store, pod.Namespace, name)
	if !ok {
		if optional != nil && *optional {
			return map[string]file{}, nil
		}
		return nil, fmt.Errorf("configmap %q not found", name)
	}
	all := map[string][]byte{}
	for key, v := range cm.Data {
		all[key] = []byte(v)
	}
	for key, v := range cm.BinaryData {
		all[key] = v
	}
	return pickItems(all, items, optional, mode, "configmap")
}

func (k *Kubelet) secretFiles(pod *corev1.Pod, name string, items []corev1.KeyToPath, optional *bool, mode int32) (map[string]file, error) {
	s, ok := dcte.Get[*corev1.Secret](k.store, pod.Namespace, name)
	if !ok {
		if optional != nil && *optional {
			return map[string]file{}, nil
		}
		return nil, fmt.Errorf("secret %q not found", name)
	}
	return pickItems(s.Data, items, optional, mode, "secret")
}

func downwardFiles(pod *corev1.Pod, items []corev1.DownwardAPIVolumeFile, ip string, mode int32) (map[string]file, error) {
	out := map[string]file{}
	for _, it := range items {
		var v string
		var err error
		switch {
		case it.FieldRef != nil:
			v, err = fieldRef(pod, it.FieldRef.FieldPath, ip)
		case it.ResourceFieldRef != nil:
			v, err = resourceRef(pod, nil, it.ResourceFieldRef)
		}
		if err != nil {
			return nil, err
		}
		m := mode
		if it.Mode != nil {
			m = *it.Mode
		}
		out[it.Path] = file{[]byte(v), fs.FileMode(m)}
	}
	return out, nil
}

func (k *Kubelet) projectedFiles(pod *corev1.Pod, p *corev1.ProjectedVolumeSource, ip string) (map[string]file, error) {
	out := map[string]file{}
	for _, s := range p.Sources {
		var files map[string]file
		var err error
		switch {
		case s.ConfigMap != nil:
			files, err = k.configMapFiles(pod, s.ConfigMap.Name, s.ConfigMap.Items, s.ConfigMap.Optional, *p.DefaultMode)
		case s.Secret != nil:
			files, err = k.secretFiles(pod, s.Secret.Name, s.Secret.Items, s.Secret.Optional, *p.DefaultMode)
		case s.DownwardAPI != nil:
			files, err = downwardFiles(pod, s.DownwardAPI.Items, ip, *p.DefaultMode)
		case s.ServiceAccountToken != nil:
			// Not issued; admission has already said so.
		}
		if err != nil {
			return nil, err
		}
		for name, f := range files {
			out[name] = f
		}
	}
	return out, nil
}

// writeFiles makes dir contain exactly files. Each file is replaced atomically.
func writeFiles(dir string, files map[string]file, fsGroup *int64) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir) // item paths come from YAML; keep them inside
	if err != nil {
		return err
	}
	defer root.Close()
	for name, f := range files {
		name = filepath.Clean(name)
		mode := f.mode
		if fsGroup != nil {
			mode |= 0o440
		}
		if cur, err := root.ReadFile(name); err == nil && bytes.Equal(cur, f.data) {
			continue
		}
		if d := filepath.Dir(name); d != "." {
			if err := root.MkdirAll(d, 0o755); err != nil {
				return err
			}
		}
		tmp := filepath.Join(filepath.Dir(name), ".s8k-"+filepath.Base(name))
		if err := root.WriteFile(tmp, f.data, 0o600); err != nil {
			return err
		}
		if fsGroup != nil {
			if err := root.Chown(tmp, 0, int(*fsGroup)); err != nil {
				return err
			}
		}
		if err := root.Chmod(tmp, mode); err != nil {
			return err
		}
		if err := root.Rename(tmp, name); err != nil {
			return err
		}
	}
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		if _, ok := files[rel]; !ok {
			return root.Remove(rel)
		}
		return nil
	})
}

// own gives a directory tree to a group, like kubelet's fsGroup handling.
func own(path string, gid int64, setgid bool) error {
	return filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := os.Lchown(p, -1, int(gid)); err != nil {
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		in, err := d.Info()
		if err != nil {
			return err
		}
		mode := in.Mode() | 0o660
		if d.IsDir() {
			mode |= 0o110
			if setgid {
				mode |= fs.ModeSetgid
			}
		}
		return os.Chmod(p, mode)
	})
}

// subPath resolves a path inside a volume without letting it out, creating a
// directory if nothing is there.
func subPath(vol, sub string) (string, error) {
	base, err := filepath.EvalSymlinks(vol)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(base)
	if err != nil {
		return "", err
	}
	defer root.Close()
	sub = filepath.Clean(sub)
	if _, err := root.Stat(sub); errors.Is(err, fs.ErrNotExist) {
		if err := root.MkdirAll(sub, 0o777); err != nil {
			return "", err
		}
		root.Chmod(sub, 0o777)
	} else if err != nil {
		return "", err
	}
	full, err := filepath.EvalSymlinks(filepath.Join(base, sub))
	if err != nil {
		return "", err
	}
	if full != base && !strings.HasPrefix(full, base+string(filepath.Separator)) {
		return "", errors.New("escapes the volume")
	}
	return full, nil
}

func isMountPoint(path string) bool {
	var a, b unix.Stat_t
	if unix.Lstat(path, &a) != nil || unix.Lstat(filepath.Dir(path), &b) != nil {
		return false
	}
	return a.Dev != b.Dev
}

// removePodDir deletes a pod's directory, taking care to unmount rather than
// delete anything mounted inside it.
func removePodDir(dir string) {
	vols, _ := os.ReadDir(filepath.Join(dir, "volumes"))
	for _, v := range vols {
		p := filepath.Join(dir, "volumes", v.Name())
		if isMountPoint(p) {
			if err := unix.Unmount(p, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil {
				log.Printf("unmounting %s: %v; leaving it alone", p, err)
				return
			}
		}
	}
	if err := os.RemoveAll(dir); err != nil {
		log.Printf("removing %s: %v", dir, err)
	}
}
