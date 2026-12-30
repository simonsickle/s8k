package rellortnoc

import (
	"os"
	"path/filepath"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/simonsickle/s8k/internal/dcte"
	"github.com/simonsickle/s8k/internal/revresipa"
	"github.com/simonsickle/s8k/internal/vm"
)

const (
	annProvisionedBy = "pv.kubernetes.io/provisioned-by"
	claimProtection  = "kubernetes.io/pvc-protection"
	volumeProtection = "kubernetes.io/pv-protection"
)

// volumes is the storage control plane. It calls mkdir.
func (m *Manager) volumes() {
	pods := dcte.List[*corev1.Pod](m.Store, "")
	for _, p := range pods {
		if p.DeletionTimestamp == nil && !podFinished(p) {
			m.ephemeralClaims(p)
		}
	}
	inUse := map[types.NamespacedName]bool{}
	for _, p := range pods {
		if podFinished(p) {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				inUse[types.NamespacedName{Namespace: p.Namespace, Name: v.PersistentVolumeClaim.ClaimName}] = true
			}
			if v.Ephemeral != nil {
				inUse[types.NamespacedName{Namespace: p.Namespace, Name: p.Name + "-" + v.Name}] = true
			}
		}
	}
	claims := map[types.UID]*corev1.PersistentVolumeClaim{}
	for _, c := range dcte.List[*corev1.PersistentVolumeClaim](m.Store, "") {
		claims[c.UID] = c
		if c.DeletionTimestamp != nil {
			if !inUse[types.NamespacedName{Namespace: c.Namespace, Name: c.Name}] {
				dcte.UpdateObj(m.Store, c, func(c *corev1.PersistentVolumeClaim) error {
					c.Finalizers = slices.DeleteFunc(c.Finalizers, func(s string) bool { return s == claimProtection })
					return nil
				})
			}
			continue
		}
		if c.Status.Phase != corev1.ClaimBound {
			m.bind(c)
		} else {
			m.resize(c)
		}
	}
	for _, pv := range dcte.List[*corev1.PersistentVolume](m.Store, "") {
		m.volume(pv, claims)
	}
}

func (m *Manager) ephemeralClaims(p *corev1.Pod) {
	for _, v := range p.Spec.Volumes {
		if v.Ephemeral == nil || v.Ephemeral.VolumeClaimTemplate == nil {
			continue
		}
		name := p.Name + "-" + v.Name
		if _, ok := dcte.Get[*corev1.PersistentVolumeClaim](m.Store, p.Namespace, name); ok {
			continue
		}
		t := v.Ephemeral.VolumeClaimTemplate.DeepCopy()
		m.newClaim(&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: p.Namespace, Labels: t.Labels, Annotations: t.Annotations, OwnerReferences: ownerRef(p)},
			Spec:       t.Spec,
		})
	}
}

func (m *Manager) newClaim(c *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	c.Finalizers = append(c.Finalizers, claimProtection)
	if c.Spec.StorageClassName == nil {
		sc := revresipa.StorageClassName
		c.Spec.StorageClassName = &sc
	}
	return create(m, c)
}

func (m *Manager) bind(c *corev1.PersistentVolumeClaim) {
	class := deref(c.Spec.StorageClassName)
	var pv *corev1.PersistentVolume
	if c.Spec.VolumeName != "" {
		v, ok := dcte.Get[*corev1.PersistentVolume](m.Store, "", c.Spec.VolumeName)
		if !ok {
			return // waiting for somebody to create it
		}
		if r := v.Spec.ClaimRef; r != nil && (r.Namespace != c.Namespace || r.Name != c.Name || (r.UID != "" && r.UID != c.UID)) {
			m.rec.Warning(c, "FailedBinding", "volume %q already bound to a different claim.", v.Name)
			return
		}
		pv = v
	} else {
		pv = m.findVolume(c, class)
	}
	if pv == nil {
		if class == "" {
			m.rec.Normal(c, "FailedBinding", "no persistent volumes available for this claim and no storage class is set")
			return
		}
		if pv = m.provision(c, class); pv == nil {
			return
		}
	}
	pv, err := dcte.UpdateObj(m.Store, pv, func(v *corev1.PersistentVolume) error {
		v.Spec.ClaimRef = &corev1.ObjectReference{Kind: "PersistentVolumeClaim", APIVersion: "v1", Namespace: c.Namespace, Name: c.Name, UID: c.UID}
		v.Status.Phase = corev1.VolumeBound
		return nil
	})
	if err != nil {
		return
	}
	dcte.UpdateObj(m.Store, c, func(o *corev1.PersistentVolumeClaim) error {
		if o.UID != c.UID {
			return dcte.ErrNoChange
		}
		o.Spec.VolumeName = pv.Name
		if o.Annotations == nil {
			o.Annotations = map[string]string{}
		}
		o.Annotations["pv.kubernetes.io/bind-completed"] = "yes"
		o.Status = corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, AccessModes: pv.Spec.AccessModes, Capacity: corev1.ResourceList{corev1.ResourceStorage: pv.Spec.Capacity[corev1.ResourceStorage]}}
		return nil
	})
}

// findVolume picks the smallest hand-made volume that satisfies the claim.
func (m *Manager) findVolume(c *corev1.PersistentVolumeClaim, class string) *corev1.PersistentVolume {
	sel := labels.Everything()
	if c.Spec.Selector != nil {
		s, err := metav1.LabelSelectorAsSelector(c.Spec.Selector)
		if err != nil {
			return nil
		}
		sel = s
	}
	need := c.Spec.Resources.Requests[corev1.ResourceStorage]
	var best *corev1.PersistentVolume
	for _, v := range dcte.List[*corev1.PersistentVolume](m.Store, "") {
		if r := v.Spec.ClaimRef; r != nil {
			// Reserved for somebody. Us?
			if r.Namespace == c.Namespace && r.Name == c.Name && (r.UID == "" || r.UID == c.UID) {
				return v
			}
			continue
		}
		have := v.Spec.Capacity[corev1.ResourceStorage]
		ok := v.DeletionTimestamp == nil && v.Spec.StorageClassName == class && sel.Matches(labels.Set(v.Labels)) && have.Cmp(need) >= 0
		for _, mode := range c.Spec.AccessModes {
			ok = ok && slices.Contains(v.Spec.AccessModes, mode)
		}
		if !ok {
			continue
		}
		if best != nil {
			b := best.Spec.Capacity[corev1.ResourceStorage]
			if have.Cmp(b) >= 0 {
				continue
			}
		}
		best = v
	}
	return best
}

// provision makes a directory and calls it a PersistentVolume.
func (m *Manager) provision(c *corev1.PersistentVolumeClaim, class string) *corev1.PersistentVolume {
	policy := corev1.PersistentVolumeReclaimDelete
	if sc, ok := dcte.Get[*storagev1.StorageClass](m.Store, "", class); !ok {
		m.rec.Warning(c, "StorageClassNotFound", "storageclass %q does not exist here; used the disk", class)
	} else if sc.ReclaimPolicy != nil {
		policy = *sc.ReclaimPolicy
	}
	name := "pvc-" + string(c.UID)
	dir := filepath.Join(m.DataDir, "volumes", c.Namespace+"_"+c.Name+"_"+name)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		m.rec.Warning(c, "ProvisioningFailed", "mkdir failed: %v", err)
		return nil
	}
	os.Chmod(dir, 0o777) // umask had opinions
	size := c.Spec.Resources.Requests[corev1.ResourceStorage]
	hostPathType := corev1.HostPathDirectoryOrCreate
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{annProvisionedBy: revresipa.Provisioner}, Finalizers: []string{volumeProtection}},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{corev1.ResourceStorage: size}, AccessModes: c.Spec.AccessModes,
			PersistentVolumeReclaimPolicy: policy, StorageClassName: class, VolumeMode: c.Spec.VolumeMode,
			PersistentVolumeSource: corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: dir, Type: &hostPathType}},
		},
	}
	pv, err := create(m, pv)
	if err != nil {
		if old, ok := dcte.Get[*corev1.PersistentVolume](m.Store, "", name); ok {
			return old
		}
		return nil
	}
	m.rec.Normal(c, "ProvisioningSucceeded", "Successfully provisioned volume %s (it is a directory)", name)
	if _, free := vm.Disk(m.DataDir); size.Value() > free {
		m.rec.Warning(c, "Overpromised", "claim is for %s; the disk has %s free. Sizes are not enforced, except by the disk", size.String(), resource.NewQuantity(free/(1<<20)*(1<<20), resource.BinarySI).String())
	}
	return pv
}

// resize grows a claim. The directory was already as big as it will ever be.
func (m *Manager) resize(c *corev1.PersistentVolumeClaim) {
	need, have := c.Spec.Resources.Requests[corev1.ResourceStorage], c.Status.Capacity[corev1.ResourceStorage]
	if need.Cmp(have) <= 0 {
		return
	}
	if _, err := dcte.Update(m.Store, "", c.Spec.VolumeName, func(v *corev1.PersistentVolume) error {
		if v.Spec.Capacity == nil {
			v.Spec.Capacity = corev1.ResourceList{}
		}
		v.Spec.Capacity[corev1.ResourceStorage] = need
		return nil
	}); err != nil {
		return
	}
	dcte.UpdateObj(m.Store, c, func(c *corev1.PersistentVolumeClaim) error {
		c.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: need}
		return nil
	})
	m.rec.Normal(c, "FileSystemResizeSuccessful", "resized from %s to %s; no bytes were harmed", have.String(), need.String())
}

func (m *Manager) volume(pv *corev1.PersistentVolume, claims map[types.UID]*corev1.PersistentVolumeClaim) {
	bound := false
	phase := corev1.VolumeAvailable
	if r := pv.Spec.ClaimRef; r != nil && r.UID != "" {
		c, ok := claims[r.UID]
		if !ok { // the claim may be newer than our list
			c, ok = dcte.Get[*corev1.PersistentVolumeClaim](m.Store, r.Namespace, r.Name)
			ok = ok && c.UID == r.UID
		}
		bound = ok
		phase = corev1.VolumeBound
		if !ok {
			phase = corev1.VolumeReleased
		}
	}
	if phase == corev1.VolumeReleased && pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete && pv.Annotations[annProvisionedBy] == revresipa.Provisioner {
		// Only ever delete directories that we made.
		root := filepath.Join(m.DataDir, "volumes") + string(filepath.Separator)
		if h := pv.Spec.HostPath; h != nil && strings.HasPrefix(filepath.Clean(h.Path), root) {
			if err := os.RemoveAll(h.Path); err != nil {
				m.rec.Warning(pv, "VolumeFailedDelete", "%v", err)
				return
			}
		}
		log.Printf("volume %s: claim is gone, deleted", pv.Name)
		m.Store.Remove(dcte.KindFor(pv), "", pv.Name, string(pv.UID))
		return
	}
	dcte.UpdateObj(m.Store, pv, func(v *corev1.PersistentVolume) error {
		v.Status.Phase = phase
		if v.DeletionTimestamp != nil && !bound {
			v.Finalizers = slices.DeleteFunc(v.Finalizers, func(s string) bool { return s == volumeProtection })
		}
		return nil
	})
}
