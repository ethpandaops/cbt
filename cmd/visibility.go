package cmd

import (
	"encoding/json"

	"github.com/ethpandaops/cbt/pkg/models"
	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

//nolint:gochecknoglobals // Cobra commands are typically global
var visibilityCmd = &cobra.Command{
	Use:   "visibility",
	Short: "Prints the resolved visibility of every model as JSON.",
	Long: `Loads the models in the config file and prints whether each is public or private, and why.
It needs only the models section of the config, and no connection to ClickHouse or Redis.`,
	Args: cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true

		config, err := loadConfigFromFile(cfgFile)
		if err != nil {
			return err
		}

		if err = config.Models.Validate(); err != nil {
			return err
		}

		log := logrus.New()
		log.SetLevel(logrus.WarnLevel)

		visibilities, err := models.Visibilities(log, &config.Models)
		if err != nil {
			return err
		}

		encoder := json.NewEncoder(cmd.OutOrStdout())
		encoder.SetIndent("", "  ")

		return encoder.Encode(visibilities)
	},
}

func init() {
	rootCmd.AddCommand(visibilityCmd)
}
