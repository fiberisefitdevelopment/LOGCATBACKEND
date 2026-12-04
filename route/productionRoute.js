// deviceRouter.js
const express = require('express');
const router = express.Router();
const { isAuth, isSuperAdmin } = require("../middleware/authMiddleware.js");
const upload = require('../helper/upload.helper');
const productionController = require("../controller/productionController.js");
const productionProductController = require("../controller/productionProductController.js");
const uploadController = require('../controller/upload.controller');

// Production routes

router.post('/add-new', isAuth, productionController.createProduction);

router.get('/production-list', isAuth, productionController.getProductionData);
router.get('/production-list/v2/:productCode', isAuth, productionController.getProductionDataV2);  // v2-version


router.get('/get-byid/:deviceId', isAuth, productionController.getProductionById);
router.get('/get-by-serialNumber/:serialNumber', isAuth, productionController.getProductionBySrNo);

router.get('/get-production-devices', isAuth, productionController.getProductionDevices);


router.put('/update-production', isAuth, productionController.updateProduction);
router.delete('/delete-byid/:id', isAuth, productionController.deleteProductionById);
router.post('/upload-production-file/:deviceId/:flag', upload.single('file'), uploadController.uploadQualityReport);
router.delete('/delete-file/:key', isAuth, uploadController.deleteProductionFile);
router.get('/get-production-file/:deviceId/:flag', isAuth, uploadController.getProductionFile);

router.get("/search-devices", isAuth, productionController.searchDevices);
router.get("/products", isAuth, productionProductController.listProducts);
router.post("/products", isAuth, isSuperAdmin, productionProductController.createProduct);
router.put("/products/:id", isAuth, isSuperAdmin, productionProductController.updateProduct);
router.delete("/products/:id", isAuth, isSuperAdmin, productionProductController.deleteProduct);

module.exports = router;
