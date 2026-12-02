package cloudsigma

import (
	"context"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/cloudsigma/cloudsigma-sdk-go/cloudsigma"
	"github.com/hashicorp/terraform-plugin-sdk/v2/diag"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/retry"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/schema"
	"github.com/hashicorp/terraform-plugin-sdk/v2/helper/validation"
)

func resourceCloudSigmaDrive() *schema.Resource {
	return &schema.Resource{
		Description: `
The drive resource allows you to manage CloudSigma drives.

Drives can be created via cloning library drives with already installed OS.
Use "cloudsigma_library_drive" data source to find UUID of the library drive.
`,

		CreateContext: resourceCloudSigmaDriveCreate,
		ReadContext:   resourceCloudSigmaDriveRead,
		UpdateContext: resourceCloudSigmaDriveUpdate,
		DeleteContext: resourceCloudSigmaDriveDelete,

		Timeouts: &schema.ResourceTimeout{
			Create: schema.DefaultTimeout(30 * time.Minute),
			Update: schema.DefaultTimeout(30 * time.Minute),
		},

		SchemaVersion: 0,

		Schema: map[string]*schema.Schema{
			"clone_drive_id": {
				Description: "The UUID of the drive that will be cloned.",
				Type:        schema.TypeString,
				Optional:    true,
				ForceNew:    true,
			},

			"media": {
				Description:      "Media representation type. It can be `cdrom` or `disk`.",
				Type:             schema.TypeString,
				Required:         true,
				ValidateDiagFunc: validation.ToDiagFunc(validation.StringInSlice([]string{"cdrom", "disk"}, false)),
			},

			"mounted_on": {
				Description: "Servers on which this drive is mounted on.",
				Type:        schema.TypeList,
				Computed:    true,
				Elem: &schema.Resource{
					Schema: map[string]*schema.Schema{
						"resource_uri": {
							Description: "The unique resource identifier of the server on which this drive is mounted on.",
							Type:        schema.TypeString,
							Computed:    true,
						},

						"uuid": {
							Description: "The UUID of the server on which the drive is mounted on.",
							Type:        schema.TypeString,
							Computed:    true,
						},
					},
				},
			},

			"name": {
				Description:      "Human readable name of the drive.",
				Type:             schema.TypeString,
				Required:         true,
				ValidateDiagFunc: validation.ToDiagFunc(validation.NoZeroValues),
			},

			"resource_uri": {
				Description: "The unique resource identifier of the drive.",
				Type:        schema.TypeString,
				Computed:    true,
			},

			"size": {
				Description:      "Size of the drive in bytes.",
				Type:             schema.TypeInt,
				Required:         true,
				ValidateDiagFunc: validation.ToDiagFunc(validation.IntAtLeast(536870912)), // 536870912 = 512MB
			},

			"status": {
				Description: "The drive status.",
				Type:        schema.TypeString,
				Computed:    true,
			},

			"storage_type": {
				Description: "Drive storage type, cannot be changed after drive creation.",
				Type:        schema.TypeString,
				Optional:    true,
				Computed:    true,
			},

			"tags": {
				Description: "A list of the tags UUIDs to be applied to the drive.",
				Type:        schema.TypeSet,
				Optional:    true,
				Computed:    true,
				Elem: &schema.Schema{
					Type:         schema.TypeString,
					ValidateFunc: validation.NoZeroValues,
				},
			},

			"uuid": {
				Description: "The UUID of the drive.",
				Type:        schema.TypeString,
				Computed:    true,
			},

			"avoid_name_prefix": {
				Description: "Start-time host anti-affinity prefix passed when restarting a mounted server after a drive resize. " +
					"Changing this attribute never updates the drive or restarts any server.",
				Type:         schema.TypeString,
				Optional:     true,
				ValidateFunc: validation.NoZeroValues,
			},

			"rolling_group": {
				Description: "Serialize size-expansion restarts for all drives sharing this group name so at most " +
					"one mounted server restarts at a time, with a circuit breaker on failure. " +
					"Time spent waiting for the group's slot counts against `timeouts.update`, so set it to cover " +
					"every earlier member's restart. " +
					"Restarts use this drive's `rolling_group`, hooks and `avoid_name_prefix`, never the mounted " +
					"server's: set the same values here as on the servers to share their group. A drive mounted on " +
					"several servers stops all of them together, in one slot. " +
					"Changing this attribute never updates the drive or restarts any server.",
				Type:         schema.TypeString,
				Optional:     true,
				ValidateFunc: validation.NoZeroValues,
			},

			"pre_restart_command": {
				Description: "Shell command run inside the `rolling_group` lock before stopping a mounted server for drive expansion. " +
					"Runs via `sh -c` only for servers that are `running`, with the same environment variables as the server's " +
					"`pre_restart_command`, except `CLOUDSIGMA_ROLLING_GROUP` is the drive's `rolling_group` and " +
					"`CLOUDSIGMA_SERVER_PRIVATE_IP` comes from the server's live `meta` only (a `private_ip` added in the same apply is not seen). " +
					"Changing this attribute never updates the drive or restarts any server.",
				Type:     schema.TypeString,
				Optional: true,
			},

			"post_restart_command": {
				Description: "Shell command run inside the `rolling_group` lock after restarting a mounted server following drive expansion. " +
					"Runs via `sh -c` only for servers that ran `pre_restart_command`, with the same environment variables. " +
					"Changing this attribute never updates the drive or restarts any server.",
				Type:     schema.TypeString,
				Optional: true,
			},
		},

		CustomizeDiff: func(ctx context.Context, diff *schema.ResourceDiff, i interface{}) error {
			oldSize, newSize := diff.GetChange("size")
			if newSize.(int) < oldSize.(int) {
				return fmt.Errorf("drives `size` can only be expanded")
			}

			oldStorageType, newStorageType := diff.GetChange("storage_type")
			if oldStorageType.(string) != "" && (newStorageType.(string) != oldStorageType.(string)) {
				return fmt.Errorf("drives `storage_type` cannot be changed after creation. "+
					"new: %s != current: %s", newStorageType.(string), oldStorageType.(string))
			}
			return nil
		},
	}
}

func resourceCloudSigmaDriveCreate(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	client := meta.(*providerClient).client

	drive := &cloudsigma.Drive{
		Media:       d.Get("media").(string),
		Name:        d.Get("name").(string),
		Size:        d.Get("size").(int),
		StorageType: d.Get("storage_type").(string),
	}

	// Clone or create drive depending on 'clone_drive_id'
	if v, ok := d.GetOk("clone_drive_id"); ok {
		cloneDriveUUID := v.(string)
		cloneRequest := &cloudsigma.DriveCloneRequest{Drive: drive}

		log.Printf("[DEBUG] Drive clone configuration: %v", cloneRequest)
		clonedDrive, _, err := client.Drives.Clone(ctx, cloneDriveUUID, cloneRequest)
		if err != nil {
			return diag.FromErr(err)
		}

		d.SetId(clonedDrive.UUID)
		log.Printf("[INFO] Drive ID: %s", d.Id())
	} else {
		createRequest := &cloudsigma.DriveCreateRequest{Drives: []cloudsigma.Drive{*drive}}

		log.Printf("[DEBUG] Drive create configuration: %v", createRequest)
		drives, _, err := client.Drives.Create(ctx, createRequest)
		if err != nil {
			return diag.FromErr(err)
		}
		createdDrive := &drives[0]

		d.SetId(createdDrive.UUID)
		log.Printf("[INFO] Drive ID: %s", d.Id())
	}

	createStateConf := &retry.StateChangeConf{
		Pending:    []string{"cloning_dst", "creating"},
		Target:     []string{"mounted", "unmounted"},
		Refresh:    driveStateRefreshFunc(ctx, client, d.Id()),
		Timeout:    d.Timeout(schema.TimeoutCreate),
		Delay:      5 * time.Second,
		MinTimeout: 3 * time.Second,
	}
	if _, err := createStateConf.WaitForStateContext(ctx); err != nil {
		return diag.Errorf("error waiting for drive (%s) to be created: %s", d.Id(), err)
	}

	// Attach tags if needed
	if v, ok := d.GetOk("tags"); ok {
		drive, _, err := client.Drives.Get(ctx, d.Id())
		if err != nil {
			return diag.FromErr(err)
		}
		drive.Tags = expandTags(v.(*schema.Set).List())

		updateRequest := &cloudsigma.DriveUpdateRequest{Drive: drive}
		log.Printf("[DEBUG] Drive update configuration (attaching tags): %v", updateRequest)
		_, _, err = client.Drives.Update(ctx, drive.UUID, updateRequest)
		if err != nil {
			return diag.FromErr(err)
		}
	}

	return resourceCloudSigmaDriveRead(ctx, d, meta)
}

func resourceCloudSigmaDriveRead(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	client := meta.(*providerClient).client

	// Refresh the Drive state
	drive, resp, err := client.Drives.Get(ctx, d.Id())
	if err != nil {
		if resp != nil && resp.StatusCode == 404 {
			d.SetId("")
			return nil
		}
		return diag.FromErr(err)
	}

	_ = d.Set("media", drive.Media)
	_ = d.Set("name", drive.Name)
	_ = d.Set("resource_uri", drive.ResourceURI)
	_ = d.Set("size", drive.Size)
	_ = d.Set("status", drive.Status)
	_ = d.Set("storage_type", drive.StorageType)
	_ = d.Set("uuid", drive.UUID)

	if err := d.Set("mounted_on", flattenMountedOn(&drive.MountedOn)); err != nil {
		return diag.Errorf("[DEBUG] Error setting Drive mounted_on - error: %#v", err)
	}

	if err := d.Set("tags", flattenTags(drive.Tags)); err != nil {
		return diag.Errorf("[DEBUG] Error setting Drive tags - error: %#v", err)
	}

	return nil
}

var driveLocalOnlyAttrs = []string{
	"avoid_name_prefix",
	"rolling_group",
	"pre_restart_command",
	"post_restart_command",
}

func resourceCloudSigmaDriveUpdate(ctx context.Context, d *schema.ResourceData, meta interface{}) (diags diag.Diagnostics) {
	pc := meta.(*providerClient)
	client := pc.client

	if !d.HasChangesExcept(driveLocalOnlyAttrs...) {
		return resourceCloudSigmaDriveRead(ctx, d, meta)
	}

	drive := &cloudsigma.Drive{
		Media:       d.Get("media").(string),
		Name:        d.Get("name").(string),
		Size:        d.Get("size").(int),
		StorageType: d.Get("storage_type").(string),
	}

	if v, ok := d.GetOk("tags"); ok {
		drive.Tags = expandTags(v.(*schema.Set).List())
	}

	updateRequest := &cloudsigma.DriveUpdateRequest{
		Drive: drive,
	}
	log.Printf("[DEBUG] Drive update configuration: %v", updateRequest)

	var mountedOns []cloudsigma.ResourceLink
	sizeChanged := d.HasChange("size")
	if sizeChanged {
		log.Printf("[DEBUG] Check if drive (%v) is mounted on any server", d.Id())
		if v, ok := d.GetOk("mounted_on"); ok {
			var err error
			mountedOns, err = expandMountedOn(v.([]interface{}))
			if err != nil {
				return diag.FromErr(err)
			}
		}
	}

	rollingGroup := d.Get("rolling_group").(string)
	preCmd := d.Get("pre_restart_command").(string)
	postCmd := d.Get("post_restart_command").(string)
	avoidPrefix := d.Get("avoid_name_prefix").(string)
	driveName := d.Get("name").(string)

	var opErr error
	var hookEnvs []map[string]string
	var stopped []string // servers this update stopped and has not started yet
	if sizeChanged && len(mountedOns) > 0 {
		// Taken before the rolling slot (always in that order, so no deadlock) and
		// released last, after any restartAfterFailure.
		serverIDs := make([]string, len(mountedOns))
		for i, m := range mountedOns {
			serverIDs[i] = m.UUID
		}
		unlock, lockErr := pc.servers.lockAll(ctx, serverIDs)
		if lockErr != nil {
			return diag.FromErr(lockErr)
		}
		defer unlock()

		release, acqErr := pc.rolling.Acquire(ctx, rollingGroup)
		if acqErr != nil {
			return diag.FromErr(acqErr)
		}
		defer func() { release(driveName, opErr) }()
		// Runs before release: any failure after the first stop must not leave servers down.
		defer func() {
			if opErr != nil {
				diags = append(diags, restartAfterFailure(ctx, client, stopped, avoidPrefix)...)
			}
		}()

		for _, mountedOn := range mountedOns {
			srv, _, getErr := client.Servers.Get(ctx, mountedOn.UUID)
			if getErr != nil {
				opErr = fmt.Errorf("error retrieving mounted server (%s): %w", mountedOn.UUID, getErr)
				return diag.FromErr(opErr)
			}
			// Hooks only for a running server, as in the server update; nil env = no post hook.
			var env map[string]string
			if srv.Status == "running" {
				env = serverHookEnv(srv.UUID, srv.Name, rollingGroup, srv.Meta)
			}
			hookEnvs = append(hookEnvs, env)
			if preCmd != "" && env != nil {
				if hookErr := runRestartHook(ctx, "pre_restart", preCmd, env); hookErr != nil {
					opErr = hookErr
					return diag.FromErr(opErr)
				}
			}
			if srv.Status != "stopped" {
				stopped = append(stopped, mountedOn.UUID)
			}
			if stopErr := stopServer(ctx, client, mountedOn.UUID); stopErr != nil {
				opErr = stopErr
				return diag.FromErr(opErr)
			}
		}
	}

	_, _, err := client.Drives.Update(ctx, d.Id(), updateRequest)
	if err != nil {
		opErr = err
		return diag.FromErr(err)
	}

	stateConf := &retry.StateChangeConf{
		Pending:    []string{"cloning_dst", "creating", "resizing"},
		Target:     []string{"mounted", "unmounted"},
		Refresh:    driveStateRefreshFunc(ctx, client, d.Id()),
		Timeout:    d.Timeout(schema.TimeoutUpdate),
		Delay:      5 * time.Second,
		MinTimeout: 3 * time.Second,
	}
	if _, err := stateConf.WaitForStateContext(ctx); err != nil {
		opErr = fmt.Errorf("error waiting for drive (%s) to be updated: %w", d.Id(), err)
		return diag.FromErr(opErr)
	}

	// Restart servers that were stopped for size expansion.
	if sizeChanged && len(mountedOns) > 0 {
		for i, mountedOn := range mountedOns {
			// A server that was already stopped stays stopped.
			if !slices.Contains(stopped, mountedOn.UUID) {
				continue
			}
			// Dropped before the attempt: a failed start is not retried, but later servers still are.
			stopped = slices.DeleteFunc(stopped, func(id string) bool { return id == mountedOn.UUID })
			if startErr := startServer(ctx, client, mountedOn.UUID, avoidPrefix); startErr != nil {
				opErr = startErr
				return diag.FromErr(opErr)
			}
			if postCmd != "" && i < len(hookEnvs) && hookEnvs[i] != nil {
				if hookErr := runRestartHook(ctx, "post_restart", postCmd, hookEnvs[i]); hookErr != nil {
					opErr = hookErr
					return diag.FromErr(opErr)
				}
			}
		}
	}

	return resourceCloudSigmaDriveRead(ctx, d, meta)
}

func resourceCloudSigmaDriveDelete(ctx context.Context, d *schema.ResourceData, meta interface{}) diag.Diagnostics {
	client := meta.(*providerClient).client

	if v, ok := d.GetOk("mounted_on"); ok {
		mountedOns, err := expandMountedOn(v.([]interface{}))
		if err != nil {
			return diag.FromErr(err)
		}

		for _, mountedOn := range mountedOns {
			err := stopServer(ctx, client, mountedOn.UUID)
			if err != nil {
				return diag.FromErr(err)
			}
		}
	}

	_, err := client.Drives.Delete(ctx, d.Id())
	if err != nil {
		return diag.FromErr(err)
	}

	d.SetId("")

	return nil
}

func driveStateRefreshFunc(ctx context.Context, client *cloudsigma.Client, uuid string) retry.StateRefreshFunc {
	return func() (interface{}, string, error) {
		drive, _, err := client.Drives.Get(ctx, uuid)
		if err != nil {
			return nil, "", fmt.Errorf("error retrieving drive with UUID %s: %s", uuid, err)
		}

		return drive, drive.Status, nil
	}
}

func expandMountedOn(config []interface{}) ([]cloudsigma.ResourceLink, error) {
	mountedOns := make([]cloudsigma.ResourceLink, 0, len(config))

	for _, res := range config {
		mountedOn := res.(map[string]interface{})

		m := cloudsigma.ResourceLink{
			ResourceURI: mountedOn["resource_uri"].(string),
			UUID:        mountedOn["uuid"].(string),
		}

		mountedOns = append(mountedOns, m)
	}

	return mountedOns, nil
}

func flattenMountedOn(mountedOns *[]cloudsigma.ResourceLink) []interface{} {
	if mountedOns != nil {
		mos := make([]interface{}, len(*mountedOns))

		for i, mountedOn := range *mountedOns {
			mo := make(map[string]interface{})

			mo["resource_uri"] = mountedOn.ResourceURI
			mo["uuid"] = mountedOn.UUID

			mos[i] = mo
		}

		return mos
	}

	return make([]interface{}, 0)
}
