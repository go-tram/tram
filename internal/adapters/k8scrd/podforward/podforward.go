// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package podforward reaches a port of a pod through the Kubernetes API, as
// kubectl port-forward does. The CLI and the dispatcher's UI use it to talk to
// the admin API of TRAM pods; the API server checks that the user of the
// config may create pods/portforward.
package podforward

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream"
)

// Forward forwards a local port on 127.0.0.1 to port of the pod until ctx
// ends and returns the local address.
func Forward(
	ctx context.Context,
	config *rest.Config,
	clientset kubernetes.Interface,
	namespace, pod string,
	port int,
) (string, error) {
	url := clientset.CoreV1().RESTClient().Post().
		Resource("pods").Namespace(namespace).Name(pod).SubResource("portforward").URL()
	transport, upgrader, err := spdy.RoundTripperFor(config)
	if err != nil {
		return "", err
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, url)
	// Like kubectl, try port forwarding over websockets first.
	if tunneling, tunnelErr := portforward.NewSPDYOverWebsocketDialer(url, config); tunnelErr == nil {
		dialer = portforward.NewFallbackDialer(tunneling, dialer, func(err error) bool {
			return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
		})
	}

	stop := make(chan struct{})
	readyCh := make(chan struct{})
	forwarder, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"},
		[]string{"0:" + strconv.Itoa(port)}, stop, readyCh, io.Discard, io.Discard)
	if err != nil {
		return "", err
	}
	errs := make(chan error, 1)
	go func() { errs <- forwarder.ForwardPorts() }()
	select {
	case <-readyCh:
	case err = <-errs:
		return "", fmt.Errorf("port-forward to %s: %w", pod, err)
	case <-ctx.Done():
		close(stop)
		return "", ctx.Err()
	}
	context.AfterFunc(ctx, func() { close(stop) })
	ports, err := forwarder.GetPorts()
	if err != nil || len(ports) == 0 {
		return "", fmt.Errorf("port-forward to %s: no local port: %w", pod, err)
	}
	return "127.0.0.1:" + strconv.Itoa(int(ports[0].Local)), nil
}

// Ready reports whether pod runs, is ready and is not terminating.
func Ready(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
